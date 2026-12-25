#pragma once
#include "actor_address.h"
#include "actor_runtime_c.h"
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <type_traits>
#include <vector>

namespace actor_runtime {
using ActorId = std::uint64_t;
using FiberId = std::uint64_t;
using MessageId = std::uint64_t;
using TypeId = std::uint32_t;
inline constexpr MessageId noCorrelation = 0;

class RuntimeError : public std::runtime_error {
public:
    explicit RuntimeError(ArStatus status);
    ArStatus Status() const noexcept;

private:
    ArStatus status{};
};

namespace detail {
struct Engine;
struct PayloadPool;
struct Route {
    std::string system{};
    uint64_t epoch = 0;
    ActorId actor = 0;
};

template <class T> constexpr void CheckPayload() {
    static_assert(std::is_class_v<T> && std::is_standard_layout_v<T> &&
                      std::is_trivially_copyable_v<T>,
                  "Use a flat C structure");
}
}

class Message final {
public:
    Message() = default;
    ~Message();
    Message(const Message&) = delete;

    Message& operator=(const Message&) = delete;
    TypeId Type() const noexcept;
    MessageId Id() const noexcept;
    MessageId CorrelationId() const noexcept;
    ActorId Sender() const noexcept;
    const std::string& SenderSystem() const noexcept;
    bool IsRemote() const noexcept;
    bool CanReply() const noexcept;
    const void* Data() const noexcept;
    size_t Size() const noexcept;

    template <class T> bool Read(T& output) const noexcept {
        detail::CheckPayload<T>();
        if (Size() != sizeof(T)) {
            return false;
        }
        std::memcpy(std::addressof(output), Data(), sizeof(T));
        return true;
    }

    MessageId Reply(TypeId typeId) const;
    template <class T> MessageId Reply(TypeId typeId, const T& payload) const {
        detail::CheckPayload<T>();
        return ReplyBytes(typeId, std::addressof(payload), sizeof(T));
    }

private:
    friend struct detail::Engine;
    MessageId ReplyBytes(TypeId typeId, const void* data, size_t size) const;
    TypeId type{};
    MessageId id{};
    MessageId correlation{};
    detail::Route source{};
    uint64_t localEpoch{};
    std::weak_ptr<detail::PayloadPool> pool{};
    std::vector<uint8_t> bytes{};
};
using MessagePtr = std::shared_ptr<const Message>;
}
