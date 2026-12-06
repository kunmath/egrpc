# Embedded / IoT C++ Porting Benchmark Candidates

This page catalogs real-world, open-source embedded/IoT/edge C++ projects that
use upstream gRPC C++ (`grpcpp`) and evaluates how well each fits as a porting
benchmark for **egrpc v0.1** (TLS-only, synchronous unary + server-streaming).

## Summary Matrix

| Project | Domain | RPC patterns used | Proto flavor | Build / Find | Fit for egrpc v0.1 |
|---|---|---|---|---|---|
| **[open-telemetry/opentelemetry-cpp](https://github.com/open-telemetry/opentelemetry-cpp)** (`exporters/otlp`, sync mode) | Edge / Linux telemetry exporter (traces, metrics, logs over OTLP/gRPC) | Sync unary (`Export`) + TLS (`SslCredentials`, mTLS, deadlines, `ResourceQuota`, metadata) | Full `protobuf` (standard OTLP `.proto`, no `LITE_RUNTIME`) | CMake `find_package` | **Best #1 benchmark** — pure sync unary + TLS/mTLS; exercises `egrpcConfig.cmake`, full `libprotobuf`, `<grpc/compression.h>`, `<grpcpp/resource_quota.h>`, `SetResourceQuota`, `StubInterface` |
| **[AkhilTThomas/kuksa-cpp-client](https://github.com/AkhilTThomas/kuksa-cpp-client)** (Eclipse Kuksa Databroker v1/v2) | Automotive / SDV embedded Linux vehicle signal client | Sync unary (`Get`, `Set`, `GetValue`, `GetValues`, `Actuate`, `PublishValue`, `GetServerInfo`) + server-streaming `Subscribe` (`ClientReader`), `WaitForConnected` | Full `protobuf` (`kuksa/val/v1`, `v2`) | CMake `find_package` | **Best #2 benchmark** — exact unary + server-streaming + `WaitForConnected` fit; requires switching its channel creds from `InsecureChannelCredentials` to `SslCredentials` (and adding bearer token via `CompositeChannelCredentials`) |
| **[phytec-labs/meta-grpc-example](https://github.com/phytec-labs/meta-grpc-example)** (`scarthgap` branch) | Yocto scarthgap BSP reference example | Sync unary (`SayHello`) + server-streaming (`SayHelloStream`) | Full `protobuf` (`hello.proto`) | Yocto + CMake `pkg_check_modules` | **Best Yocto packaging benchmark** — target client side only (drop `grpc_server` / reflection); swap `grpc_client.cpp` to `SslCredentials` and link `egrpc` + `egrpc-codegen-native` |
| **[viamrobotics/viam-cpp-sdk](https://github.com/viamrobotics/viam-cpp-sdk)** | Robotics / edge Linux SDK | Sync unary + server-streaming, `<grpc/grpc.h>`, `grpc::Version()`, `CreateCustomChannel` | Full `protobuf` | CMake / pkg-config | **Partial / stretch benchmark** — direct dial uses `experimental::TlsCredentials` (`set_check_call_host(false)`) and default dial uses a Rust WebRTC proxy over `unix:` / `InsecureChannelCredentials`, both outside v0.1 scope |

## Detailed Notes

### 1. `open-telemetry/opentelemetry-cpp` (OTLP gRPC Exporter, `ENABLE_ASYNC_EXPORT=OFF`)

- **Why it matters for IoT:** Exporting traces, metrics and logs from Linux gateways/edge appliances to an OTLP collector over TLS/mTLS is one of the most common real-world gRPC C++ client workloads, and pulling in upstream `libgrpc++` + 40 `libabsl_*` libraries just to push telemetry is a major flash/RAM pain point.
- **Observed gRPC APIs in `exporters/otlp/src/otlp_grpc_client.cc`:**
  - `#include <grpc/compression.h>`, `<grpcpp/resource_quota.h>`, `<grpcpp/security/credentials.h>`, `<grpcpp/support/channel_arguments.h>`
  - `grpc::SslCredentialsOptions` (CA, client cert, client key), `grpc::CreateCustomChannel`
  - `ChannelArguments::SetUserAgentPrefix`, `SetResourceQuota(ResourceQuota)`, `SetCompressionAlgorithm(GRPC_COMPRESS_GZIP)`, `SetServiceConfigJSON`
  - `ClientContext::set_deadline`, `AddMetadata`
  - Pure synchronous unary calls via `StubInterface::Export`
  - Full `google::protobuf::Message` protos (without `option optimize_for = LITE_RUNTIME`)
- **What egrpc already satisfies:** Every header, type, and synchronous call path above is now present in egrpc (including full `libprotobuf` compatibility, `<grpc/compression.h>`, `<grpcpp/resource_quota.h>`, and `SetResourceQuota`).
- **Porting deltas:** Build with `-DWITH_OTLP_GRPC=ON` and sync mode (`ENABLE_ASYNC_EXPORT` off), `use_ssl_credentials = true`, and regenerate OTLP `.grpc.pb.*` stubs with the pinned `grpc_cpp_plugin` v1.85.4. (Async export mode uses `stub->async()` callback API, which is out of scope for v0.1.)

### 2. `AkhilTThomas/kuksa-cpp-client` (Eclipse Kuksa Databroker Client)

- **Why it matters for IoT / Automotive:** Eclipse Kuksa Databroker is a flagship embedded Linux / SDV gRPC server (Vehicle Signal Specification). Its C++ client exercises egrpc's exact sweet spot: request/response unary calls plus long-lived server-streaming subscriptions (`VAL::Subscribe`).
- **Observed gRPC APIs in `src/kuksa_client_impl.cpp`:**
  - `grpc::CreateChannel`, `Channel::WaitForConnected(deadline)`
  - `VAL::NewStub`, `VAL::StubInterface`
  - Unary calls (`Get`, `Set`, `GetValue`, `GetValues`, `Actuate`, `PublishValue`, `GetServerInfo`)
  - Server-streaming `Subscribe` returning `std::unique_ptr<grpc::ClientReader<SubscribeResponse>>`, read loop + `Finish()`
- **Porting deltas:** Replace `grpc::InsecureChannelCredentials()` in `connect_v1` / `connect_v2` with `grpc::SslCredentials(...)` (optionally wrapped with `grpc::CompositeChannelCredentials` for Kuksa JWT auth), switch CMake from `find_package(gRPC)` to `find_package(egrpc CONFIG REQUIRED)` (`egrpc::egrpc`), and optionally replace the manual detached subscribe thread with `egrpc::resilient_stream`.

### 3. `phytec-labs/meta-grpc-example` (`scarthgap`)

- **Why it matters for Yocto:** Directly targets **Yocto scarthgap** (egrpc's supported LTS) with a minimal `SayHello` (unary) + `SayHelloStream` (server-streaming) client.
- **Porting deltas:** Keep the client recipe only (drop `grpc_server` and `grpc++_reflection`), switch `DEPENDS` from `grpc grpc-native` to `egrpc protobuf protobuf-native egrpc-codegen-native`, use `egrpc-grpc_cpp_plugin`, and pass `grpc::SslCredentials` instead of `InsecureChannelCredentials`. Ideal for measuring real Yocto rootfs image size delta against `meta-oe`'s `grpc`.

### 4. `viamrobotics/viam-cpp-sdk`

- **Why it is useful as a stretch diagnostic:** Exercises `<grpc/grpc.h>`, `grpc::Version()`, `CreateCustomChannel`, and multi-service generated stubs, while highlighting the two most common features requested *outside* v0.1 scope: `unix:` domain sockets / `InsecureChannelCredentials` (for local sidecar/proxy IPC) and `grpc::experimental::TlsCredentials`.

## Recommended Benchmark Sequence

1. **Yocto image-size benchmark:** Port `phytec-labs/meta-grpc-example` client on scarthgap (`qemuarm64`) to compare full rootfs delta (`egrpc` vs `meta-oe`'s `grpc`).
2. **Real-world telemetry unary benchmark:** Port `opentelemetry-cpp` sync OTLP gRPC exporter over TLS/mTLS against a real OpenTelemetry Collector.
3. **Real-world unary + server-stream benchmark:** Port `kuksa-cpp-client` over TLS against `kuksa-databroker` (both unmodified `ClientReader` and `egrpc::resilient_stream`).
