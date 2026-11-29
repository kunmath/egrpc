// egrpc — the egrpc::ChannelConfig → ChannelOptions mapping behind
// egrpc::CreateChannel (design §4.6), exposed for unit tests.
#pragma once

#include "core/channel_impl.h"
#include "egrpc/channel_config.h"

namespace egrpc {
namespace internal {

// Maps every non-TLS ChannelConfig field onto ChannelOptions. `config` is
// assumed to have passed Validate().
ChannelOptions ChannelOptionsFromConfig(const ChannelConfig& config);

}  // namespace internal
}  // namespace egrpc
