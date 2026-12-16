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
std::string Directory() {
    return "/tmp/actor17-" + std::to_string(::geteuid());
}
std::string Path(const std::string& name) {
    return Directory() + "/" + name + ".sock";
}

sockaddr_un Address(const std::string& path) {
    sockaddr_un value{};
    value.sun_family = AF_UNIX;
    if (path.size() >= sizeof(value.sun_path))
        throw RuntimeError(ArInvalidArgument);
    std::memcpy(value.sun_path, path.c_str(), path.size() + 1);
    return value;
}

void CheckDirectory() {
    auto dir = Directory();
    ::mkdir(dir.c_str(), 0700);
    struct stat info{};
    if (::lstat(dir.c_str(), &info) || !S_ISDIR(info.st_mode) || info.st_uid != ::geteuid() ||
        (info.st_mode & 077) != 0)
        throw RuntimeError(ArIpcError);
}
int Claim(const std::string& lockPath) {
    CheckDirectory();
    int fd = ::open(lockPath.c_str(), O_CLOEXEC | O_NOFOLLOW | O_CREAT | O_RDWR, 0600);
    if (fd < 0)
        throw RuntimeError(ArIpcError);
    if (::flock(fd, LOCK_EX | LOCK_NB)) {
        ::close(fd);
        throw RuntimeError(ArNameInUse);
    }
    struct stat opened{};
    if (::fstat(fd, &opened) || !opened.st_nlink) {
        ::close(fd);
        throw RuntimeError(ArNameInUse);
    }
    return fd;
}

}
bool ValidFrame(const Header& header, size_t length, size_t maximum) {
    if (header.magic != signature || header.size > maximum)
        return false;
    if (header.size + sizeof(Header) != length)
        return false;
    if (header.source[47] || header.target[47])
        return false;
    return ValidName(header.source) && (header.receiver || ValidName(header.target));
}

Transport::Transport(Engine& engine) : engine(engine) {}
Transport::~Transport() {
    Close();
}
void Transport::Close() {
    closed = true;
    if (thread.joinable())
        thread.join();
    if (socketFd >= 0)
        ::close(std::exchange(socketFd, -1));
    if (lockFd >= 0) {
        ::unlink(path.c_str());
        ::unlink(lockPath.c_str());
        ::close(std::exchange(lockFd, -1));
    }
}

void Transport::Listen() {
    path = Path(engine.config.name);
    auto addr = Address(path);
    lockPath = Directory() + "/" + engine.config.name + ".lock";
    lockFd = Claim(lockPath);
    ::unlink(path.c_str());
    socketFd = ::socket(AF_UNIX, SOCK_DGRAM, 0);
    if (socketFd < 0)
        throw RuntimeError(ArIpcError);
    ::fcntl(socketFd, F_SETFD, FD_CLOEXEC);
    int capacity = static_cast<int>(engine.config.maxMessageSize + sizeof(Header) + 1024);
    ::setsockopt(socketFd, SOL_SOCKET, SO_SNDBUF, &capacity, sizeof(capacity));
    int receiveCapacity = 128 * 1024;
    ::setsockopt(socketFd, SOL_SOCKET, SO_RCVBUF, &receiveCapacity, sizeof(receiveCapacity));
    if (::bind(socketFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
        throw RuntimeError(ArIpcError);
    std::vector<uint8_t> storage(sizeof(Header) + engine.config.maxMessageSize + 1);
    thread = std::thread([this, buffer = std::move(storage)]() mutable {
        pollfd descriptor{socketFd, POLLIN, 0};
        while (!closed) {
            if (::poll(&descriptor, 1, 10) <= 0)
                continue;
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
        if (errno == ENOENT || errno == ECONNREFUSED)
            throw RuntimeError(ArSystemNotFound);
        throw RuntimeError(ArIpcError);
    }
}

void Transport::Receive(std::vector<uint8_t>& buffer) {
    sockaddr_un from{};
    socklen_t length = sizeof(from);
    auto count = ::recvfrom(socketFd, buffer.data(), buffer.size(), MSG_DONTWAIT,
                            reinterpret_cast<sockaddr*>(&from), &length);
    if (count < static_cast<ssize_t>(sizeof(Header)))
        throw RuntimeError(ArIpcError);
    Header header{};
    std::memcpy(&header, buffer.data(), sizeof(header));
    if (!ValidFrame(header, static_cast<size_t>(count), engine.config.maxMessageSize))
        throw RuntimeError(ArIpcError);
    from.sun_path[sizeof(from.sun_path) - 1] = 0;
    if (Path(header.source) != from.sun_path)
        throw RuntimeError(ArIpcError);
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
