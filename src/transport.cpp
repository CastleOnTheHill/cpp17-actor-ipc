#include "frame.h"
#include "internal.h"
#include <cerrno>
#include <fcntl.h>
#include <poll.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

namespace actor_runtime::detail {
namespace {
void CloseQuietly(int fd) noexcept {
    // Cleanup close: the original failure is already reported and close errors are not actionable.
    (void)::close(fd);
}

void SetBuffer(int fd, int option, const char* name, int value) noexcept {
    if (::setsockopt(fd, SOL_SOCKET, option, &value, sizeof(value)) != 0) {
        int code = errno;
        LogLine(LogLevel::Warn) << "ipc setsockopt failed option=" << name << " errno=" << code;
    }
}

std::string Directory() {
    return "/tmp/actor17-" + std::to_string(::geteuid());
}

std::string Path(const std::string& name) {
    return Directory() + "/" + name + ".sock";
}

sockaddr_un Address(const std::string& path) {
    sockaddr_un value{};
    value.sun_family = AF_UNIX;
    if (path.size() >= sizeof(value.sun_path)) {
        LogLine(LogLevel::Debug) << "ipc path too long bytes=" << path.size();
        throw RuntimeError(ArInvalidArgument);
    }
    std::memcpy(value.sun_path, path.c_str(), path.size() + 1);
    return value;
}

void CheckDirectory() {
    auto dir = Directory();
    // An existing directory is expected after the first process; lstat below validates the result.
    (void)::mkdir(dir.c_str(), 0700);
    struct stat info{};
    if (::lstat(dir.c_str(), &info) || !S_ISDIR(info.st_mode) || info.st_uid != ::geteuid() ||
        (info.st_mode & 077) != 0) {
        LogLine(LogLevel::Error) << "ipc directory invalid path=" << dir;
        throw RuntimeError(ArIpcError);
    }
}

bool SameFile(const std::string& path, const struct stat& expected) {
    struct stat actual{};
    return !::lstat(path.c_str(), &actual) && actual.st_dev == expected.st_dev &&
           actual.st_ino == expected.st_ino;
}

int OpenLock(const std::string& path, bool& created) {
    constexpr int flags = O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK | O_RDWR;
    int fd = ::open(path.c_str(), flags | O_CREAT | O_EXCL, 0600);
    created = fd >= 0;
    if (!created && errno == EEXIST) {
        fd = ::open(path.c_str(), flags);
    }
    if (fd < 0) {
        int code = errno;
        LogLine(LogLevel::Error) << "ipc lock open failed path=" << path << " errno=" << code;
        throw RuntimeError(ArIpcError);
    }
    return fd;
}

int Claim(const std::string& lockPath, bool& created) {
    CheckDirectory();
    int fd = OpenLock(lockPath, created);
    struct stat opened{};
    if (::fstat(fd, &opened) || !S_ISREG(opened.st_mode) || opened.st_size) {
        CloseQuietly(fd);
        LogLine(LogLevel::Warn) << "ipc lock file invalid path=" << lockPath;
        throw RuntimeError(ArIpcError);
    }
    if (::flock(fd, LOCK_EX | LOCK_NB) || !SameFile(lockPath, opened)) {
        CloseQuietly(fd);
        LogLine(LogLevel::Warn) << "ipc lock busy path=" << lockPath;
        throw RuntimeError(ArNameInUse);
    }
    return fd;
}

void RemoveStaleSocket(int fd, const std::string& path, const sockaddr_un& addr) {
    struct stat node{};
    if (::lstat(path.c_str(), &node)) {
        if (errno == ENOENT) {
            return;
        }
        int code = errno;
        LogLine(LogLevel::Error) << "ipc socket lstat failed path=" << path << " errno=" << code;
        throw RuntimeError(ArIpcError);
    }
    if (!S_ISSOCK(node.st_mode)) {
        LogLine(LogLevel::Warn) << "ipc path exists and is not a socket path=" << path;
        throw RuntimeError(ArIpcError);
    }
    if (::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == 0 ||
        errno != ECONNREFUSED) {
        LogLine(LogLevel::Warn) << "ipc socket already in use path=" << path;
        throw RuntimeError(ArNameInUse);
    }
    if (!SameFile(path, node) || ::unlink(path.c_str())) {
        LogLine(LogLevel::Error) << "ipc stale socket cleanup failed path=" << path;
        throw RuntimeError(ArIpcError);
    }
    LogLine(LogLevel::Info) << "ipc stale socket removed path=" << path;
}

bool ValidRoute(const Header& header) {
    if (!header.senderEpoch || !header.id || header.reserved) {
        return false;
    }
    if (!header.receiver) {
        return !header.receiverEpoch && ValidName(header.target);
    }
    return header.receiverEpoch && !header.target[0] && header.correlation;
}
}

bool ValidFrame(const Header& header, size_t length, size_t maximum) {
    if (header.magic != signature || header.size > maximum) {
        return false;
    }
    if (header.size + sizeof(Header) != length) {
        return false;
    }
    if (header.source[47] || header.target[47]) {
        return false;
    }
    return ValidName(header.source) && ValidRoute(header);
}

Transport::Transport(Engine& engine) : engine(engine) {}

Transport::~Transport() {
    Close();
}

void Transport::Close() {
    closed = true;
    if (thread.joinable()) {
        thread.join();
    }
    if (socketFd >= 0) {
        if (boundSocket.st_ino && SameFile(path, boundSocket)) {
            if (::unlink(path.c_str()) != 0) {
                int code = errno;
                LogLine(LogLevel::Warn)
                    << "ipc socket cleanup failed path=" << path << " errno=" << code;
            }
        }
        CloseQuietly(std::exchange(socketFd, -1));
    }
    ReleaseLock();
}

void Transport::ReleaseLock() {
    if (lockFd < 0) {
        return;
    }
    struct stat lock{};
    if (createdLock && !::fstat(lockFd, &lock) && SameFile(lockPath, lock)) {
        // Best-effort removal; an unused empty lock file is safe to reuse.
        (void)::unlink(lockPath.c_str());
    }
    CloseQuietly(std::exchange(lockFd, -1));
}

void Transport::Listen() {
    path = Path(engine.config.name);
    auto addr = Address(path);
    lockPath = Directory() + "/" + engine.config.name + ".lock";
    lockFd = Claim(lockPath, createdLock);
    socketFd = ::socket(AF_UNIX, SOCK_DGRAM, 0);
    if (socketFd < 0) {
        int code = errno;
        LogLine(LogLevel::Error) << "ipc socket create failed errno=" << code;
        throw RuntimeError(ArIpcError);
    }
    if (::fcntl(socketFd, F_SETFD, FD_CLOEXEC)) {
        int code = errno;
        LogLine(LogLevel::Error) << "ipc fcntl failed errno=" << code;
        throw RuntimeError(ArIpcError);
    }
    RemoveStaleSocket(socketFd, path, addr);
    int capacity = static_cast<int>(engine.config.maxMessageSize + sizeof(Header) + 1024);
    SetBuffer(socketFd, SO_SNDBUF, "SO_SNDBUF", capacity);
    int receiveCapacity = 128 * 1024;
    SetBuffer(socketFd, SO_RCVBUF, "SO_RCVBUF", receiveCapacity);
    if (::bind(socketFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr))) {
        int code = errno;
        LogLine(LogLevel::Error) << "ipc bind failed path=" << path << " errno=" << code;
        throw RuntimeError(ArIpcError);
    }
    if (::lstat(path.c_str(), &boundSocket)) {
        int code = errno;
        LogLine(LogLevel::Error) << "ipc socket lstat failed path=" << path << " errno=" << code;
        throw RuntimeError(ArIpcError);
    }
    LogLine(LogLevel::Info) << "ipc listening system=" << engine.config.name << " path=" << path;
    std::vector<uint8_t> storage(sizeof(Header) + engine.config.maxMessageSize + 1);
    thread = std::thread([this, buffer = std::move(storage)]() mutable {
        pollfd descriptor{socketFd, POLLIN, 0};
        while (!closed) {
            if (::poll(&descriptor, 1, 10) <= 0) {
                continue;
            }
            try {
                Receive(buffer);
            } catch (...) {
                ++engine.dropped;
            }
        }
    });
}

void Transport::Send(const Destination& target, const Packet& packet) {
    auto addr = Address(Path(target.address.system));
    Header header{};
    header.magic = signature;
    header.senderEpoch = packet.source.epoch;
    header.receiverEpoch = target.epoch;
    header.sender = packet.source.actor;
    header.receiver = target.instance;
    header.id = packet.id;
    header.correlation = packet.correlation;
    header.type = packet.type;
    header.size = static_cast<uint32_t>(packet.size);
    std::memcpy(header.source, packet.source.system.data(), packet.source.system.size());
    std::memcpy(header.target, target.address.name.data(), target.address.name.size());
    iovec parts[] = {{&header, sizeof(header)}, {const_cast<void*>(packet.data), packet.size}};
    msghdr outgoing{};
    outgoing.msg_name = &addr;
    outgoing.msg_namelen = sizeof(addr);
    outgoing.msg_iov = parts;
    outgoing.msg_iovlen = 2;
    if (::sendmsg(socketFd, &outgoing, MSG_DONTWAIT) < 0) {
        int code = errno;
        if (code == ENOENT || code == ECONNREFUSED) {
            LogLine(LogLevel::Warn)
                << "ipc target unreachable system=" << target.address.system << " errno=" << code;
            throw RuntimeError(ArSystemNotFound);
        }
        LogLine(LogLevel::Error) << "ipc send failed system=" << target.address.system
                                 << " errno=" << code;
        throw RuntimeError(ArIpcError);
    }
}

void Transport::Receive(std::vector<uint8_t>& buffer) {
    sockaddr_un from{};
    socklen_t length = sizeof(from);
    auto count = ::recvfrom(socketFd, buffer.data(), buffer.size(), MSG_DONTWAIT,
                            reinterpret_cast<sockaddr*>(&from), &length);
    if (count < 0) {
        int code = errno;
        LogLine(LogLevel::Warn) << "ipc recvfrom failed errno=" << code;
        throw RuntimeError(ArIpcError);
    }
    if (count < static_cast<ssize_t>(sizeof(Header))) {
        LogLine(LogLevel::Warn) << "ipc datagram too short bytes=" << count;
        throw RuntimeError(ArIpcError);
    }
    Header header{};
    std::memcpy(&header, buffer.data(), sizeof(header));
    if (!ValidFrame(header, static_cast<size_t>(count), engine.config.maxMessageSize)) {
        LogLine(LogLevel::Warn) << "ipc frame invalid bytes=" << count << " magic=" << header.magic
                                << " type=" << header.type;
        throw RuntimeError(ArIpcError);
    }
    from.sun_path[sizeof(from.sun_path) - 1] = 0;
    if (Path(header.source) != from.sun_path) {
        LogLine(LogLevel::Warn) << "ipc source path mismatch source=" << header.source;
        throw RuntimeError(ArIpcError);
    }
    Destination target{{{}, header.target}, header.receiver, header.receiverEpoch};
    Packet packet{header.type,
                  header.id,
                  header.correlation,
                  {header.source, header.senderEpoch, header.sender},
                  buffer.data() + sizeof(header),
                  header.size};
    engine.Deliver(target, packet);
}
}
