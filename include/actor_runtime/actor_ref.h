#pragma once
#include "message.h"
namespace actor_runtime {
class ActorRef final {
public:
    ActorRef() = default;
    ActorId Id() const noexcept;
    ActorAddress Address() const;
    explicit operator bool() const noexcept;
    bool IsAlive() const;
    MessageId Send(TypeId typeId) const;
    template <class T>
    MessageId Send(TypeId typeId, const T& payload, MessageId correlation = noCorrelation) const {
        detail::CheckPayload<T>();
        return SendBytes(typeId, std::addressof(payload), sizeof(T), correlation);
    }

private:
    friend struct detail::Engine;
    friend class ActorSystem;
    explicit ActorRef(ActorId id);
    MessageId SendBytes(TypeId typeId, const void* data, size_t size, MessageId correlation) const;
    ActorId id = 0;
};
}
