# Embedded / IoT C++ Porting Benchmark Candidates

This page catalogs real-world, open-source embedded/IoT/edge C++ projects that
use upstream gRPC C++ (`grpcpp`) and evaluates how well each fits as a porting
benchmark for **egrpc v0.1** (TLS-only, synchronous unary + server-streaming).

> **Status:** Both `open-telemetry/opentelemetry-cpp` (sync OTLP gRPC exporter:
> traces, metrics, and logs) and `AkhilTThomas/kuksa-cpp-client` (Eclipse Kuksa
> Databroker v2: unary + `WaitForConnected` + server-streaming `Subscribe` + JWT
> auth) have been **empirically built and verified end-to-end over TLS** against
> unmodified upstream `grpcio` servers (see below). The remaining entries are
> source-inspected candidates (inspected December 2026).

## Summary Matrix

| Project | Domain | RPC patterns used | Proto flavor | Build / Find | Fit for egrpc v0.1 |
|---|---|---|---|---|---|
| **[open-telemetry/opentelemetry-cpp](https://github.com/open-telemetry/opentelemetry-cpp)** (`ba9ba5e`, 1.31.0-dev, `exporters/otlp`, sync mode) | Edge / Linux telemetry exporter (traces, metrics, logs over OTLP/gRPC) | Sync unary (`Export`) + TLS (`SslCredentials`, mTLS, deadlines, `ResourceQuota`, metadata) | Full `protobuf` (standard OTLP `.proto`, no `LITE_RUNTIME`) | CMake `find_package(gRPC)` | **Verified working (0 source edits)** — all 3 OTLP gRPC exporters (`traces`/`metrics`/`logs`) and examples built and exported cleanly over TLS to an upstream `grpcio` OTLP collector via a 15-line `gRPCConfig.cmake` shim |
| **[AkhilTThomas/kuksa-cpp-client](https://github.com/AkhilTThomas/kuksa-cpp-client)** (`master`, Eclipse Kuksa Databroker v1/v2) | Automotive / SDV embedded Linux vehicle signal client | Sync unary (`Get`, `Set`, `GetValue`, `GetValues`, `Actuate`, `PublishValue`, `GetServerInfo`) + server-streaming `Subscribe` (`ClientReader`), `WaitForConnected` | Full `protobuf` (`kuksa/val/v1`, `v2`, `sdv/databroker/v1`) | CMake `find_package(gRPC)` | **Verified working** — builds unmodified (0 CMake/source edits) via the same `gRPCConfig.cmake` shim; with `SslCredentials` + `CompositeChannelCredentials(AccessTokenCredentials)` in `connect_v2`, unary + `WaitForConnected` + server-streaming `Subscribe` passed end-to-end over TLS against an upstream `grpcio` Kuksa VAL v2 server |
| **[phytec-labs/meta-grpc-example](https://github.com/phytec-labs/meta-grpc-example)** (`scarthgap` branch) | Yocto scarthgap BSP reference example | Sync unary (`SayHello`) + server-streaming (`SayHelloStream`) | Full `protobuf` (`hello.proto`) | Yocto + CMake `pkg_check_modules` | **Best Yocto packaging candidate** — target client side only (drop `grpc_server` / reflection); swap `grpc_client.cpp` to `SslCredentials` and run against a TLS-enabled server, linking `egrpc` + `egrpc-codegen-native` |
| **[viamrobotics/viam-cpp-sdk](https://github.com/viamrobotics/viam-cpp-sdk)** (`main`) | Robotics / edge Linux SDK | Sync unary + server-streaming, `<grpc/grpc.h>`, `grpc::Version()`, `CreateCustomChannel` | Full `protobuf` | CMake / pkg-config | **Stretch diagnostic only** — direct dial uses `experimental::TlsCredentials` (`set_check_call_host(false)`) and default dial uses a Rust WebRTC proxy over `unix:` / `InsecureChannelCredentials`, both outside v0.1 scope |

## Detailed Notes

### 1. `open-telemetry/opentelemetry-cpp` (OTLP gRPC Exporter, sync mode) — **Verified end-to-end**

- **Why it matters for IoT:** Exporting traces, metrics and logs from Linux gateways/edge appliances to an OTLP collector over TLS/mTLS is one of the most common real-world gRPC C++ client workloads, and pulling in upstream `libgrpc++` + 40 `libabsl_*` libraries just to push telemetry is a major flash/RAM pain point.
- **Observed gRPC APIs in `exporters/otlp/src/otlp_grpc_client.cc`:**
  - `#include <grpc/compression.h>`, `<grpcpp/resource_quota.h>`, `<grpcpp/security/credentials.h>`, `<grpcpp/support/channel_arguments.h>`
  - `grpc::SslCredentialsOptions` (CA, client cert, client key), `grpc::CreateCustomChannel`
  - `ChannelArguments::SetUserAgentPrefix`, `SetResourceQuota(ResourceQuota)`, `SetCompressionAlgorithm(GRPC_COMPRESS_GZIP)`, `SetServiceConfigJSON`
  - `ClientContext::set_deadline`, `AddMetadata`
  - Pure synchronous unary calls via `StubInterface::Export`
  - Full `google::protobuf::Message` protos (without `option optimize_for = LITE_RUNTIME`)
- **Empirical verification (`opentelemetry-cpp` @ `ba9ba5e`, `opentelemetry-proto` @ `790608c`, Ubuntu 24.04 x86-64, GCC 13.3.0, system `libprotobuf` 3.21.12, `egrpc` @ `da6ee12`):**
  - **Zero edits to `opentelemetry-cpp` source or CMakeLists.** Supplying a 15-line `gRPCConfig.cmake` adapter on `CMAKE_PREFIX_PATH` that calls `find_package(egrpc CONFIG REQUIRED)` and maps `gRPC::grpc++` → `egrpc::egrpc_shared` and `gRPC::grpc_cpp_plugin` → `tools/bin/grpc_cpp_plugin` was sufficient.
  - Configured with `-DOTELCPP_WITH_OTLP_GRPC=ON -DOTELCPP_WITH_OTLP_HTTP=OFF -DOTELCPP_WITH_ASYNC_EXPORT_PREVIEW=OFF -DBUILD_TESTING=OFF -DOTELCPP_WITH_EXAMPLES=ON` (async export uses `stub->async()` callback API, which is out of scope for v0.1). Note: `opentelemetry-cpp` still passes `generate_mock_code=true` to `protoc`, which is harmless when `BUILD_TESTING=OFF` because the generated `*_mock.grpc.pb.h` headers are never included.
  - Built all three OTLP gRPC exporters (`opentelemetry_exporter_otlp_grpc`, `opentelemetry_exporter_otlp_grpc_metrics`, `opentelemetry_exporter_otlp_grpc_log`) and all three example binaries (`example_otlp_grpc`, `example_otlp_grpc_log`, `example_otlp_grpc_metric`) cleanly on the first build.
  - Ran all three unmodified example binaries over TLS against an upstream Python `grpcio` OTLP collector implementing `TraceService`, `MetricsService`, and `LogsService`: exit code `0`, zero stderr errors, wire `user-agent: OTel-OTLP-Exporter-Cpp/1.31.0-dev grpc-c++-egrpc/0.1.0`, **6 spans**, **11 metric batches**, and **1 log record** received intact.
  - Runtime `.so` closure of `example_otlp_grpc` (`ldd`): `libegrpc.so.0`, `libprotobuf.so.32`, `libssl.so.3`, `libcrypto.so.3`, `libnghttp2.so.14`, `libz.so.1` (+ `libopentelemetry_proto*.so` and libc/libstdc++) — **0 `libabsl_*`, 0 `libgrpc*`, 0 `libupb`, 0 `libcares`, 0 `libre2`**.

### 2. `AkhilTThomas/kuksa-cpp-client` (Eclipse Kuksa Databroker Client) — **Verified end-to-end**

- **Why it matters for IoT / Automotive:** Eclipse Kuksa Databroker is a flagship embedded Linux / SDV gRPC server (Vehicle Signal Specification). Its C++ client exercises egrpc's exact sweet spot: request/response unary calls plus long-lived server-streaming subscriptions (`VAL::Subscribe`).
- **Observed gRPC APIs in `src/kuksa_client_impl.cpp`:**
  - `grpc::CreateChannel`, `Channel::WaitForConnected(deadline)`
  - `VAL::NewStub`, `VAL::StubInterface`
  - Unary calls (`Get`, `Set`, `GetValue`, `GetValues`, `Actuate`, `PublishValue`, `GetServerInfo`)
  - Server-streaming `Subscribe` returning `std::unique_ptr<grpc::ClientReader<SubscribeResponse>>`, read loop + `Finish()`
- **Empirical verification (`kuksa-cpp-client` `master`, Ubuntu 24.04 x86-64, GCC 13.3.0, system `libprotobuf` 3.21.12, `spdlog` 1.14.1, `egrpc` @ `da6ee12`):**
  - **Builds unmodified (0 source/CMake edits)** using the same 15-line `gRPCConfig.cmake` adapter (`libkuksaclient.so`, `example_v1`, `example_v2`, and all 7 `.proto` files across `kuksa/val/v1`, `kuksa/val/v2`, and `sdv/databroker/v1`; `egrpc::egrpc_shared`'s `cxx_std_17` requirement automatically upgrades Kuksa's C++14 targets to C++17). Build with `ENABLE_UNIT_TESTS=OFF` (its unit tests use `generate_mock_code=true`).
  - Switching `connect_v2` from `InsecureChannelCredentials()` to `SslCredentials(...)` wrapped with `CompositeChannelCredentials(..., AccessTokenCredentials(jwt))` ran `WaitForConnected`, `GetServerInfo`, `PublishValue`, `GetValue`, and server-streaming `Subscribe` (`ClientReader`, 3 streamed updates) end-to-end over TLS against an upstream Python `grpcio` `kuksa.val.v2.VAL` server with verified `authorization: Bearer <jwt>` headers on every RPC.
  - `readelf -d libkuksaclient.so` `DT_NEEDED`: `libprotobuf.so.32`, `libegrpc.so.0`, and standard C/C++ runtime only (**0 `libabsl_*`**).
  - Optional next step for production devices: replace Kuksa's manual detached subscribe thread with `egrpc::resilient_stream`.

### 3. `phytec-labs/meta-grpc-example` (`scarthgap`)

- **Why it matters for Yocto:** Directly targets **Yocto scarthgap** (egrpc's supported LTS) with a minimal `SayHello` (unary) + `SayHelloStream` (server-streaming) client.
- **Required porting deltas:**
  - Keep the client recipe only (drop `grpc_server` and `grpc++_reflection`).
  - Switch `DEPENDS` from `grpc grpc-native` to `egrpc protobuf protobuf-native egrpc-codegen-native`, invoke `egrpc-grpc_cpp_plugin`, and link via `find_package(egrpc CONFIG REQUIRED)` (`egrpc::egrpc`) or `pkg_check_modules(EGRPC REQUIRED egrpc)`.
  - Switch `grpc_client.cpp` from `InsecureChannelCredentials()` to `SslCredentials(...)` and run it against a TLS-enabled upstream server (the example repo's sample `grpc_server.cpp` is plaintext).
  - Ideal for measuring real Yocto rootfs image size delta against `meta-oe`'s `grpc`.

### 4. `viamrobotics/viam-cpp-sdk`

- **Why it is useful as a stretch diagnostic:** Exercises `<grpc/grpc.h>`, `grpc::Version()`, `CreateCustomChannel`, and multi-service generated stubs, while highlighting the two most common features requested *outside* v0.1 scope: `unix:` domain sockets / `InsecureChannelCredentials` (for local sidecar/proxy IPC) and `grpc::experimental::TlsCredentials`.

## Recommended Benchmark Sequence

1. **Yocto image-size benchmark:** Port `phytec-labs/meta-grpc-example` client on scarthgap (`qemuarm64`) against a TLS server to measure full rootfs delta (`egrpc` vs `meta-oe`'s `grpc`).
2. **Real-world telemetry unary benchmark:** Port `opentelemetry-cpp` sync OTLP gRPC exporter over TLS/mTLS against a real OpenTelemetry Collector.
3. **Real-world unary + server-stream benchmark:** Port `kuksa-cpp-client` over TLS against `kuksa-databroker` (both unmodified `ClientReader` and `egrpc::resilient_stream`).
