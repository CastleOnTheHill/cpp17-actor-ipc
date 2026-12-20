#pragma once
#include <string>
namespace actor_runtime {
struct ActorAddress {
    std::string system{};
    std::string name{};
};
}
