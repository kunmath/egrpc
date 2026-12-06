"""Consumer packaging & installation tests for egrpc.

Verifies that `cmake --install` produces a self-contained install tree usable
by external C++ projects via:
  1. CMake `find_package(egrpc CONFIG REQUIRED)` with `egrpc::egrpc` (shared)
     and `egrpc::egrpc_static` (static);
  2. `pkg-config --cflags --libs egrpc` (shared) and `--static`;
  3. Full `libprotobuf` (`google::protobuf::Message`, non-LITE_RUNTIME) as well
     as `protobuf-lite`, with zero `libprotobuf*` or `libabsl*` DT_NEEDED in
     `libegrpc.so`.
"""

import os
import re
import shutil
import subprocess
import textwrap

import pytest

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _build_dir():
    return os.environ.get("EGRPC_BUILD_DIR") or os.path.join(_REPO_ROOT, "build")


def _detect_sanitizers(build_dir):
    cache = os.path.join(build_dir, "CMakeCache.txt")
    if not os.path.isfile(cache):
        return ""
    with open(cache, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            m = re.match(r"^EGRPC_SANITIZE:STRING=(.*)$", line.strip())
            if m:
                return m.group(1).strip()
    return ""


@pytest.fixture(scope="module")
def installed_prefix(tmp_path_factory):
    bdir = _build_dir()
    if not os.path.isfile(os.path.join(bdir, "CMakeCache.txt")):
        pytest.skip("build directory not configured: {}".format(bdir))
    prefix = tmp_path_factory.mktemp("egrpc_install")
    subprocess.run(
        ["cmake", "--install", bdir, "--prefix", str(prefix)],
        check=True,
        capture_output=True,
        text=True,
    )
    return prefix, _detect_sanitizers(bdir)


def _find_installed_lib(prefix, name):
    for libdir in ("lib", "lib64", "lib/x86_64-linux-gnu", "lib/aarch64-linux-gnu"):
        cand = prefix / libdir / name
        if cand.exists():
            return cand
    matches = list(prefix.rglob(name))
    assert matches, "could not find {} under {}".format(name, prefix)
    return matches[0]


def test_installed_shared_library_has_no_protobuf_or_abseil_linkage(installed_prefix):
    prefix, _ = installed_prefix
    so_path = _find_installed_lib(prefix, "libegrpc.so")
    readelf = shutil.which("readelf")
    if not readelf:
        pytest.skip("readelf not available")
    proc = subprocess.run(
        [readelf, "-d", str(so_path)],
        check=True,
        capture_output=True,
        text=True,
    )
    needed = [
        m.group(1)
        for line in proc.stdout.splitlines()
        for m in [re.search(r"\(NEEDED\)\s+Shared library: \[([^\]]+)\]", line)]
        if m
    ]
    assert any(lib.startswith("libssl.so") for lib in needed), needed
    assert any(lib.startswith("libnghttp2.so") for lib in needed), needed
    assert not any("protobuf" in lib for lib in needed), needed
    assert not any("absl" in lib for lib in needed), needed


def test_cmake_find_package_shared_static_and_full_protobuf(installed_prefix, tmp_path):
    prefix, sanitize = installed_prefix
    src_dir = tmp_path / "consumer_src"
    bld_dir = tmp_path / "consumer_bld"
    src_dir.mkdir()

    # Consumer using full google::protobuf::Message (wrappers.pb.h, NOT LITE_RUNTIME),
    # grpc::CreateCustomChannel, CompositeChannelCredentials, AccessTokenCredentials,
    # ResourceQuota, steady_clock set_deadline, and <grpc/compression.h> / <grpc/grpc.h>.
    (src_dir / "main.cc").write_text(
        textwrap.dedent(
            """\
            #include <google/protobuf/message.h>
            #include <google/protobuf/wrappers.pb.h>
            #include <grpc/compression.h>
            #include <grpc/grpc.h>
            #include <grpcpp/grpcpp.h>
            #include <grpcpp/impl/client_unary_call.h>
            #include <grpcpp/resource_quota.h>

            #include <chrono>
            #include <type_traits>

            int main() {
              static_assert(std::is_base_of<google::protobuf::Message,
                                            google::protobuf::StringValue>::value,
                            "StringValue must be a full google::protobuf::Message");

              grpc::SslCredentialsOptions ssl;
              auto creds = grpc::CompositeChannelCredentials(
                  grpc::SslCredentials(ssl), grpc::AccessTokenCredentials("test-tok"));
              grpc::ChannelArguments args;
              args.SetInt(GRPC_ARG_MAX_CONCURRENT_STREAMS, 32);
              grpc::ResourceQuota quota("consumer");
              quota.SetMaxThreads(2);
              args.SetResourceQuota(quota);
              args.SetCompressionAlgorithm(GRPC_COMPRESS_GZIP);

              auto ch = grpc::CreateCustomChannel("127.0.0.1:1", creds, args);
              grpc::ClientContext ctx;
              ctx.set_deadline(std::chrono::steady_clock::now() + std::chrono::seconds(5));
              ctx.TryCancel();

              google::protobuf::StringValue req;
              req.set_value("hello-full-protobuf");
              google::protobuf::StringValue resp;
              grpc::internal::RpcMethod method("/pkg.Svc/Echo",
                                               grpc::internal::RpcMethod::NORMAL_RPC);
              grpc::Status st =
                  grpc::internal::BlockingUnaryCall(ch.get(), method, &ctx, req, &resp);
              return st.error_code() == grpc::StatusCode::CANCELLED ? 0 : 1;
            }
            """
        ),
        encoding="utf-8",
    )

    san_cmake = ""
    if sanitize:
        san_cmake = (
            "add_compile_options(-fsanitize={} -fno-omit-frame-pointer)\n"
            "add_link_options(-fsanitize={} -fno-omit-frame-pointer)\n"
        ).format(sanitize, sanitize)

    (src_dir / "CMakeLists.txt").write_text(
        textwrap.dedent(
            """\
            cmake_minimum_required(VERSION 3.16)
            project(egrpc_consumer CXX)
            {san_cmake}
            find_package(egrpc CONFIG REQUIRED)
            find_package(PkgConfig REQUIRED)
            pkg_check_modules(PROTOBUF REQUIRED IMPORTED_TARGET protobuf)

            add_executable(consumer_shared main.cc)
            target_link_libraries(consumer_shared PRIVATE egrpc::egrpc PkgConfig::PROTOBUF)

            add_executable(consumer_static main.cc)
            target_link_libraries(consumer_static PRIVATE egrpc::egrpc_static PkgConfig::PROTOBUF)
            """
        ).format(san_cmake=san_cmake),
        encoding="utf-8",
    )

    subprocess.run(
        ["cmake", "-S", str(src_dir), "-B", str(bld_dir),
         "-DCMAKE_PREFIX_PATH={}".format(prefix)],
        check=True,
        capture_output=True,
        text=True,
    )
    subprocess.run(
        ["cmake", "--build", str(bld_dir), "-j"],
        check=True,
        capture_output=True,
        text=True,
    )

    so_dir = _find_installed_lib(prefix, "libegrpc.so").parent
    run_env = os.environ.copy()
    ld_prev = run_env.get("LD_LIBRARY_PATH", "")
    run_env["LD_LIBRARY_PATH"] = "{}:{}".format(so_dir, ld_prev) if ld_prev else str(so_dir)

    for binary in ("consumer_shared", "consumer_static"):
        res = subprocess.run(
            [str(bld_dir / binary)],
            env=run_env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert res.returncode == 0, (binary, res.stdout, res.stderr)


def test_pkgconfig_shared_and_static_link(installed_prefix, tmp_path):
    prefix, sanitize = installed_prefix
    pc_file = _find_installed_lib(prefix, "egrpc.pc")
    pc_dir = pc_file.parent
    so_dir = _find_installed_lib(prefix, "libegrpc.so").parent

    env = os.environ.copy()
    prev_pc = env.get("PKG_CONFIG_PATH", "")
    env["PKG_CONFIG_PATH"] = "{}:{}".format(pc_dir, prev_pc) if prev_pc else str(pc_dir)

    # egrpc.pc must not force protobuf-lite on consumers.
    pc_text = pc_file.read_text(encoding="utf-8")
    assert "protobuf-lite" not in pc_text, pc_text

    src = tmp_path / "pc_consumer.cc"
    src.write_text(
        textwrap.dedent(
            """\
            #include <egrpc/channel_config.h>
            #include <grpcpp/channel.h>
            #include <grpcpp/create_channel.h>
            #include <grpcpp/support/config.h>

            int main() {
              auto ch = egrpc::CreateChannel("127.0.0.1:443", egrpc::ChannelConfig());
              return (ch != nullptr && !grpc::Version().empty()) ? 0 : 1;
            }
            """
        ),
        encoding="utf-8",
    )

    cxx = os.environ.get("CXX", "g++")
    san_flags = ["-fsanitize=" + sanitize, "-fno-omit-frame-pointer"] if sanitize else []

    # Shared link via pkg-config
    cflags = subprocess.check_output(
        ["pkg-config", "--cflags", "egrpc"], env=env, text=True
    ).split()
    libs = subprocess.check_output(
        ["pkg-config", "--libs", "egrpc"], env=env, text=True
    ).split()
    out_shared = tmp_path / "pc_shared"
    subprocess.run(
        [cxx, "-std=c++17", *san_flags, str(src), *cflags, *libs,
         "-Wl,-rpath," + str(so_dir), "-o", str(out_shared)],
        check=True,
        capture_output=True,
        text=True,
    )
    res = subprocess.run([str(out_shared)], capture_output=True, text=True, timeout=15)
    assert res.returncode == 0, (res.stdout, res.stderr)

    # Static archive link via pkg-config --static
    static_libs = subprocess.check_output(
        ["pkg-config", "--static", "--libs", "egrpc"], env=env, text=True
    ).split()
    a_path = _find_installed_lib(prefix, "libegrpc.a")
    # Replace -legrpc with the explicit libegrpc.a path so the linker uses the
    # static archive while keeping system deps dynamic.
    static_cmd_libs = [str(a_path) if tok == "-legrpc" else tok for tok in static_libs]
    out_static = tmp_path / "pc_static"
    subprocess.run(
        [cxx, "-std=c++17", *san_flags, str(src), *cflags, *static_cmd_libs,
         "-o", str(out_static)],
        check=True,
        capture_output=True,
        text=True,
    )
    res = subprocess.run([str(out_static)], capture_output=True, text=True, timeout=15)
    assert res.returncode == 0, (res.stdout, res.stderr)
