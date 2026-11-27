# M1 integration probe: driven by the pytest harness (tests/test_tls.py),
# not registered with ctest — it needs a live server.

add_executable(egrpc_tls_connect tls_connect_main.cc)
target_include_directories(egrpc_tls_connect PRIVATE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(egrpc_tls_connect PRIVATE egrpc_static egrpc_warnings)

# M2 probe: session bring-up + keepalive, driven by tests/test_keepalive.py.
add_executable(egrpc_h2_keepalive h2_keepalive_main.cc)
target_include_directories(egrpc_h2_keepalive PRIVATE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(egrpc_h2_keepalive PRIVATE egrpc_static egrpc_warnings)

# route_guide protobuf-lite messages (checked-in gencode; see
# docs/codegen-pinning.md "Message codegen vs. stub codegen"). Separate
# target: generated code is not held to egrpc_warnings.
add_library(route_guide_proto STATIC
  ${PROJECT_SOURCE_DIR}/examples/route_guide/gen/route_guide.pb.cc)
target_include_directories(route_guide_proto PUBLIC
  ${PROJECT_SOURCE_DIR}/examples/route_guide/gen)
target_link_libraries(route_guide_proto PUBLIC PkgConfig::ProtobufLite)

# M3 probe: hand-rolled unary call via the temporary internal API, driven by
# tests/test_unary.py.
add_executable(egrpc_unary_call unary_call_main.cc)
target_include_directories(egrpc_unary_call PRIVATE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(egrpc_unary_call PRIVATE egrpc_static route_guide_proto egrpc_warnings)

# M5 probe: server-streaming flow-control / memory high-water probe driven by
# tests/test_streaming.py.
add_executable(egrpc_stream_probe stream_probe_main.cc)
target_include_directories(egrpc_stream_probe PRIVATE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(egrpc_stream_probe PRIVATE egrpc_static route_guide_proto egrpc_warnings)

# M6 probe: reconnect/backoff, wait-for-ready, keepalive enforcement, GOAWAY
# drain & replace, bounded shutdown, and failure origin, driven by
# tests/test_reconnect.py, tests/test_shutdown.py and tests/test_keepalive.py.
# Uses both the internal ChannelImpl and the public shim via the unmodified
# generated route_guide stubs (exempt from -Werror like the example client).
add_executable(egrpc_resilience_probe
  resilience_probe_main.cc
  ${PROJECT_SOURCE_DIR}/examples/route_guide/gen/route_guide.grpc.pb.cc)
set_source_files_properties(
  ${PROJECT_SOURCE_DIR}/examples/route_guide/gen/route_guide.grpc.pb.cc
  PROPERTIES COMPILE_OPTIONS "-w")
target_include_directories(egrpc_resilience_probe PRIVATE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(egrpc_resilience_probe PRIVATE egrpc_static route_guide_proto egrpc_warnings)

# TLS-through-the-shim probe: in-memory mTLS (SslCredentialsOptions), SSL
# target name override and default authority via the unmodified generated
# route_guide stubs, driven by tests/test_tls.py.
add_executable(egrpc_shim_tls_probe
  shim_tls_probe_main.cc
  ${PROJECT_SOURCE_DIR}/examples/route_guide/gen/route_guide.grpc.pb.cc)
target_link_libraries(egrpc_shim_tls_probe PRIVATE egrpc_static route_guide_proto egrpc_warnings)
