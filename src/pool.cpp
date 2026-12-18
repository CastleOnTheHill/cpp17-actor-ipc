#include "internal.h"

namespace actor_runtime::detail {
static size_t SizeClass(size_t bytes) {
    size_t bin = 0;
    while (bytes > (64U << bin)) {
        ++bin;
    }
    return bin;
}

PayloadPool::PayloadPool(size_t count) {
    for (auto& bin : bins) {
        bin.reserve(count);
    }
}

PayloadPool::Buffer PayloadPool::Copy(const void* data, size_t size) {
    if (!size) {
        return {};
    }
    auto index = SizeClass(size);
    Buffer result;
    {
        std::lock_guard lock(mutex);
        auto& bin = bins.at(index);
        if (!bin.empty()) {
            result = std::move(bin.back());
            bin.pop_back();
        }
    }
    result.reserve(64U << index);
    auto* begin = static_cast<const uint8_t*>(data);
    result.assign(begin, begin + size);
    return result;
}

void PayloadPool::Release(Buffer buffer) {
    if (buffer.empty()) {
        return;
    }
    auto index = SizeClass(buffer.size());
    buffer.clear();
    std::lock_guard lock(mutex);
    auto& bin = bins[index];
    if (bin.size() < bin.capacity()) {
        bin.push_back(std::move(buffer));
    }
}
}
