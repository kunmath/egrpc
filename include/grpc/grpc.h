// egrpc shim — <grpc/grpc.h>: umbrella for the C-core enum/macro headers egrpc
// exposes (channel arg names, compression types, connectivity state). Upstream
// C++ clients often include <grpc/grpc.h> for GRPC_ARG_* constants.
#pragma once

#include <grpc/impl/channel_arg_names.h>
#include <grpc/impl/compression_types.h>
#include <grpc/impl/connectivity_state.h>
