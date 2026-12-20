#pragma once
#include <cstddef>
#include <cstdint>
namespace actor_runtime::detail {
struct Header {
    uint64_t senderEpoch{}, receiverEpoch{}, sender{}, receiver{}, id{}, correlation{};
    uint32_t magic{}, type{}, size{}, reserved{};
    char source[48]{}, target[48]{};
};
constexpr uint32_t signature = 0x41523101;
static_assert(sizeof(Header) == 160);
bool ValidFrame(const Header& header, std::size_t length, std::size_t maximum);
}
