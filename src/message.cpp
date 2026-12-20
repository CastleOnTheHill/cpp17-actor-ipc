#include "internal.h"

namespace actor_runtime::detail {
static std::atomic<MessageId> nextMessage{1};

static ActorId SenderId() {
    return currentCell ? currentCell->actor->Id() : 0;
}

Cell& Engine::Resolve(const Destination& target) {
    ActorId id = target.instance;
    if (!id) {
        auto it = names.find(target.address.name);
        if (it == names.end()) {
            LogLine(LogLevel::Debug) << "actor not found name=" << target.address.name;
            throw RuntimeError(ArActorNotFound);
        }
        id = it->second;
    }
    auto cell = Lookup(id);
    if (!cell) {
        LogLine(LogLevel::Debug) << "actor stopped id=" << id << " name=" << target.address.name;
        throw RuntimeError(ArActorStopped);
    }
    return *cell;
}

void Engine::CheckPayloadSize(size_t size) const {
    if (size > config.maxMessageSize) {
        LogLine(LogLevel::Warn) << "message too large size=" << size
                                << " limit=" << config.maxMessageSize;
        throw RuntimeError(ArTooLarge);
    }
}

MessageId Engine::Send(const Destination& target, ArRequest request, MessageId correlation,
                       ActorId sender) {
    Packet packet{request.typeId, nextMessage++, correlation, {config.name, epoch, sender},
                  request.data,   request.size};
    LogLine(LogLevel::Debug) << "send id=" << packet.id << " type=" << packet.type
                             << " size=" << packet.size << " target=" << target.address.system
                             << "/" << target.address.name;
    RoutePacket(target, packet);
    return packet.id;
}

void Engine::RoutePacket(const Destination& target, const Packet& packet) {
    CheckPayloadSize(packet.size);
    if (!target.instance && !ValidName(target.address.name)) {
        LogLine(LogLevel::Debug) << "invalid target actor name=" << target.address.name;
        throw RuntimeError(ArInvalidArgument);
    }
    auto& name = target.address.system;
    if (name.empty() || name == config.name) {
        Deliver(target, packet);
        return;
    }
    if (!config.enableIpc || !ValidName(name)) {
        LogLine(LogLevel::Debug) << "target system unreachable system=" << name;
        throw RuntimeError(ArSystemNotFound);
    }
    std::lock_guard lock(mutex);
    RequireRunning();
    transport.Send(target, packet);
}

void Engine::Deliver(const Destination& target, const Packet& packet) {
    if (target.epoch && target.epoch != epoch) {
        LogLine(LogLevel::Warn) << "stale target epoch dropped id=" << packet.id
                                << " name=" << target.address.name;
        throw RuntimeError(ArActorStopped);
    }
    auto message = std::make_shared<Message>();
    message->type = packet.type;
    message->id = packet.id;
    message->correlation = packet.correlation;
    message->source = packet.source;
    message->localEpoch = epoch;
    message->pool = pool;
    message->bytes = pool->Copy(packet.data, packet.size);

    std::lock_guard lock(mutex);
    RequireRunning();
    if (target.instance == anonymousId) {
        ReplyToCaller(std::move(message));
        return;
    }
    auto& cell = Resolve(target);
    if (cell.mailbox.size() >= config.maxMailboxSize) {
        LogLine(LogLevel::Warn) << "mailbox full name=" << cell.actor->Name()
                                << " limit=" << config.maxMailboxSize;
        throw RuntimeError(ArMailboxFull);
    }
    cell.mailbox.push_back(std::move(message));
    BindCaller(packet, cell.actor->Id());
    cell.lastMessage = Clock::now();
    cell.owner.changed.notify_one();
    LogLine(LogLevel::Debug) << "deliver id=" << packet.id << " type=" << packet.type
                             << " name=" << cell.actor->Name();
}

void Engine::BindCaller(const Packet& packet, ActorId actor) {
    if (packet.source.actor != anonymousId || packet.source.epoch != epoch) {
        return;
    }
    auto found = calls.find(packet.id);
    if (found != calls.end()) {
        found->second->localTarget = actor;
    }
}

void Engine::FailCalls(ActorId actor) {
    auto now = Clock::now();
    for (auto& entry : calls) {
        auto& pending = *entry.second;
        if (pending.localTarget == actor && !pending.response && now < pending.deadline) {
            pending.stopped = true;
            pending.changed.notify_one();
            LogLine(LogLevel::Debug)
                << "call interrupted target actor=" << actor << " correlation=" << entry.first;
        }
    }
}

void Engine::ReplyToCaller(MessagePtr message) {
    auto it = calls.find(message->CorrelationId());
    if (it == calls.end() || it->second->stopped || it->second->response ||
        Clock::now() >= it->second->deadline) {
        ++dropped;
        LogLine(LogLevel::Warn) << "reply dropped correlation=" << message->CorrelationId();
        return;
    }
    it->second->response = std::move(message);
    it->second->changed.notify_one();
    LogLine(LogLevel::Debug) << "reply accepted correlation="
                             << it->second->response->CorrelationId();
}

MessagePtr Engine::Call(const ActorAddress& target, ArRequest request, Time deadline) {
    Pending pending;
    pending.deadline = deadline;
    Packet packet{request.typeId, nextMessage++, 0, {config.name, epoch, anonymousId},
                  request.data,   request.size};
    {
        std::lock_guard lock(mutex);
        RequireRunning();
        if (calls.size() >= config.maxPendingCalls) {
            LogLine(LogLevel::Warn)
                << "pending call limit reached limit=" << config.maxPendingCalls;
            throw RuntimeError(ArLimitReached);
        }
        calls.emplace(packet.id, &pending);
    }
    try {
        RoutePacket({target}, packet);
        std::unique_lock lock(mutex);
        pending.changed.wait_until(lock, deadline,
                                   [&] { return stopping || pending.stopped || pending.response; });
        calls.erase(packet.id);
        if (!pending.response) {
            RequireRunning();
        }
    } catch (...) {
        std::lock_guard lock(mutex);
        calls.erase(packet.id);
        throw;
    }
    if (!pending.response) {
        LogLine(LogLevel::Debug) << "call failed correlation=" << packet.id
                                 << " stopped=" << pending.stopped;
        throw RuntimeError(pending.stopped ? ArActorStopped : ArTimeout);
    }
    LogLine(LogLevel::Debug) << "call completed correlation=" << packet.id
                             << " type=" << pending.response->Type();
    return std::move(pending.response);
}
}

namespace actor_runtime {
using namespace detail;
RuntimeError::RuntimeError(ArStatus status)
    : std::runtime_error(ArStrError(status)), status(status) {}

ArStatus RuntimeError::Status() const noexcept {
    return status;
}

MessageId ActorSystem::Send(const ActorAddress& target, TypeId typeId) const {
    return SendBytes(target, typeId, nullptr, 0, 0);
}

MessageId ActorSystem::SendBytes(const ActorAddress& target, TypeId typeId, const void* data,
                                 size_t size, MessageId correlation) const {
    return Acquire()->Send({target}, {typeId, data, size}, correlation, SenderId());
}

MessageId ActorRef::Send(TypeId typeId) const {
    return SendBytes(typeId, nullptr, 0, 0);
}

MessageId ActorRef::SendBytes(TypeId typeId, const void* data, size_t size,
                              MessageId correlation) const {
    if (!id || id == anonymousId) {
        throw RuntimeError(ArInvalidArgument);
    }
    return Acquire()->Send({{}, id}, {typeId, data, size}, correlation, SenderId());
}

Message::~Message() {
    if (auto owner = pool.lock()) {
        owner->Release(std::move(bytes));
    }
}

TypeId Message::Type() const noexcept {
    return type;
}

MessageId Message::Id() const noexcept {
    return id;
}

MessageId Message::CorrelationId() const noexcept {
    return correlation;
}

ActorId Message::Sender() const noexcept {
    return IsRemote() ? 0 : source.actor;
}

const std::string& Message::SenderSystem() const noexcept {
    return source.system;
}

bool Message::IsRemote() const noexcept {
    return source.epoch != localEpoch;
}

bool Message::CanReply() const noexcept {
    return source.actor != 0;
}

const void* Message::Data() const noexcept {
    return bytes.data();
}

size_t Message::Size() const noexcept {
    return bytes.size();
}

MessageId Message::Reply(TypeId typeId) const {
    return ReplyBytes(typeId, nullptr, 0);
}

MessageId Message::ReplyBytes(TypeId typeId, const void* data, size_t size) const {
    auto engine = Acquire();
    if (!CanReply()) {
        LogLine(LogLevel::Debug) << "reply without sender id=" << id;
        throw RuntimeError(ArInvalidArgument);
    }
    if (localEpoch != engine->epoch) {
        LogLine(LogLevel::Debug) << "reply from stale epoch id=" << id;
        throw RuntimeError(ArActorStopped);
    }
    return engine->Send({{source.system, {}}, source.actor, source.epoch}, {typeId, data, size}, id,
                        detail::SenderId());
}
}
