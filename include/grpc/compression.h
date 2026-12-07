// egrpc shim — <grpc/compression.h>: forwards to <grpc/impl/compression_types.h>
// so upstream C++ clients including <grpc/compression.h> (e.g. OTLP exporters)
// compile unchanged. egrpc never compresses (design §5.1).
#pragma once

#include <grpc/impl/compression_types.h>
