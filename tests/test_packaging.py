"""Consumer packaging & installation tests for egrpc.

Verifies that `cmake --install` produces a self-contained install tree usable
by external C++ projects via:
  1. Zero protobuf header dependencies across all libegrpc translation units;
  2. Zero `libprotobuf*` or `libabsl*` DT_NEEDED in `libegrpc.so`;
  3. CMake `find_package(egrpc CONFIG REQUIRED)` with `egrpc::egrpc` (shared)
     and `egrpc::egrpc_static` (static), plus full `libprotobuf`
     (`google::protobuf::Message`, non-LITE_RUNTIME);
  4. Shared-only SDK layout (matching a default Yocto `-dev` SDK without
     `-staticdev`, i.e. no `libegrpc.a` and no `egrpcStaticTargets*.cmake`);
  5. `pkg-config` with `DESTDIR` + `PKG_CONFIG_SYSROOT_DIR` (simulating Yocto
     cross-sysroot), asserting no doubled sysroot prefix, for both shared and
     explicit `libegrpc.a` static linking.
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


def _read_cmake_cache_var(build_dir, name):
    cache = os.path.join(build_dir, "CMakeCache.txt")
    if not os.path.isfile(cache):
        return ""
    pattern = re.compile(r"^{}:[A-Z]+=(.*)$".format(re.escape(name)))
    with open(cache, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            m = pattern.match(line.strip())
            if m:
                return m.group(1).strip()
    return ""


def _cxx_compiler(build_dir):
    return _read_cmake_cache_var(build_dir, "CMAKE_CXX_COMPILER") or os.environ.get("CXX", "g++")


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
    return (
        prefix,
        _read_cmake_cache_var(bdir, "EGRPC_SANITIZE"),
        _cxx_compiler(bdir),
        bdir,
    )


def _find_installed_lib(prefix, name):
    for libdir in ("lib", "lib64", "lib/x86_64-linux-gnu", "lib/aarch64-linux-gnu"):
        cand = prefix / libdir / name
        if cand.exists():
            return cand
    matches = list(prefix.rglob(name))
    assert matches, "could not find {} under {}".format(name, prefix)
    return matches[0]


def test_library_sources_have_zero_protobuf_header_dependencies(installed_prefix):
    """Every translation unit compiled into libegrpc must be protobuf-free so
    clean builds (e.g. `bitbake egrpc` without protobuf in DEPENDS) succeed."""
    _, _, cxx, _ = installed_prefix
    src_root = os.path.join(_REPO_ROOT, "src")
    cc_files = []
    for root, _, files in os.walk(src_root):
        for fn in sorted(files):
            if fn.endswith(".cc"):
                cc_files.append(os.path.join(root, fn))
    assert cc_files

    for cc in cc_files:
        proc = subprocess.run(
            [
                cxx,
                "-std=c++17",
                "-M",
                "-I" + os.path.join(_REPO_ROOT, "include"),
                "-I" + src_root,
                cc,
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        assert "google/protobuf" not in proc.stdout, (cc, proc.stdout)


def test_installed_shared_library_has_no_protobuf_or_abseil_linkage(installed_prefix):
    prefix, _, _, _ = installed_prefix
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


def test_installed_shared_library_hides_internal_symbols(installed_prefix):
    """libegrpc.so exports the public grpc:: / egrpc:: API (including RTTI
    typeinfo/vtable for grpc::Channel) and hides egrpc::internal::* symbols
    via the linker version script."""
    prefix, _, _, _ = installed_prefix
    so_path = _find_installed_lib(prefix, "libegrpc.so")
    nm = shutil.which("nm")
    if not nm:
        pytest.skip("nm not available")
    proc = subprocess.run(
        [nm, "-D", "--defined-only", "-C", str(so_path)],
        check=True,
        capture_output=True,
        text=True,
    )
    lines = proc.stdout.splitlines()
    leaked = [
        line for line in lines
        if re.search(r"\s+[TWVRBD]\s+(?:vtable for |typeinfo (?:name )?for )?egrpc::internal::", line)
    ]
    assert not leaked, leaked
    for required in (
        "typeinfo for grpc::Channel",
        "vtable for grpc::Channel",
        "egrpc::CreateChannel(",
        "egrpc::SetLogSink(",
        "grpc::CreateCustomChannel(",
    ):
        assert any(required in line for line in lines), (required, lines)


def _write_full_protobuf_consumer(src_dir):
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
            #include <typeinfo>

            int main() {
              static_assert(std::is_base_of<google::protobuf::Message,
                                            google::protobuf::StringValue>::value,
                            "StringValue must be a full google::protobuf::Message");

              grpc::SslCredentialsOptions ssl;
              auto creds = grpc::CompositeChannelCredentials(
                  grpc::SslCredentials(ssl), grpc::AccessTokenCredentials("test-tok"));
              grpc::ChannelArguments args;
              grpc::ResourceQuota quota("consumer");
              quota.SetMaxThreads(2);
              args.SetResourceQuota(quota);
              args.SetCompressionAlgorithm(GRPC_COMPRESS_GZIP);

              auto ch = grpc::CreateCustomChannel("127.0.0.1:1", creds, args);
              grpc::ChannelInterface* iface = ch.get();
              if (dynamic_cast<grpc::Channel*>(iface) == nullptr ||
                  typeid(*iface) != typeid(grpc::Channel)) {
                return 2;
              }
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


def test_cmake_find_package_shared_static_and_full_protobuf(installed_prefix, tmp_path):
    prefix, sanitize, cxx, _ = installed_prefix
    src_dir = tmp_path / "consumer_src"
    bld_dir = tmp_path / "consumer_bld"
    src_dir.mkdir()
    _write_full_protobuf_consumer(src_dir)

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
            find_package(egrpc 0.1 CONFIG REQUIRED)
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
        [
            "cmake",
            "-S",
            str(src_dir),
            "-B",
            str(bld_dir),
            "-DCMAKE_CXX_COMPILER=" + cxx,
            "-DCMAKE_PREFIX_PATH={}".format(prefix),
        ],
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


def test_cmake_find_package_shared_only_sdk_layout(installed_prefix, tmp_path):
    """Simulates a default Yocto scarthgap SDK (-dev installed, -staticdev
    absent): libegrpc.a and egrpcStaticTargets*.cmake are removed, and
    find_package(egrpc CONFIG REQUIRED) + egrpc::egrpc must still succeed."""
    prefix, sanitize, cxx, _ = installed_prefix
    sdk_prefix = tmp_path / "shared_only_sdk"
    shutil.copytree(prefix, sdk_prefix, symlinks=True)

    # Remove static archive and static export files as Yocto -staticdev split does.
    static_lib = _find_installed_lib(sdk_prefix, "libegrpc.a")
    static_lib.unlink()
    cmake_dir = _find_installed_lib(sdk_prefix, "egrpcConfig.cmake").parent
    removed_static_exports = list(cmake_dir.glob("egrpcStaticTargets*.cmake"))
    assert removed_static_exports, "expected egrpcStaticTargets*.cmake in {}".format(cmake_dir)
    for f in removed_static_exports:
        f.unlink()

    src_dir = tmp_path / "sdk_consumer_src"
    bld_dir = tmp_path / "sdk_consumer_bld"
    src_dir.mkdir()
    _write_full_protobuf_consumer(src_dir)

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
            project(egrpc_sdk_consumer CXX)
            {san_cmake}
            find_package(egrpc CONFIG REQUIRED)
            if(TARGET egrpc::egrpc_static)
              message(FATAL_ERROR "egrpc::egrpc_static should not be defined in shared-only SDK")
            endif()
            find_package(PkgConfig REQUIRED)
            pkg_check_modules(PROTOBUF REQUIRED IMPORTED_TARGET protobuf)

            add_executable(sdk_consumer main.cc)
            target_link_libraries(sdk_consumer PRIVATE egrpc::egrpc PkgConfig::PROTOBUF)
            """
        ).format(san_cmake=san_cmake),
        encoding="utf-8",
    )

    subprocess.run(
        [
            "cmake",
            "-S",
            str(src_dir),
            "-B",
            str(bld_dir),
            "-DCMAKE_CXX_COMPILER=" + cxx,
            "-DCMAKE_PREFIX_PATH={}".format(sdk_prefix),
            # Prove shared-only SDKs do not even search for OpenSSL or Nghttp2.
            "-DCMAKE_DISABLE_FIND_PACKAGE_OpenSSL=ON",
            "-DCMAKE_DISABLE_FIND_PACKAGE_Nghttp2=ON",
        ],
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

    so_dir = _find_installed_lib(sdk_prefix, "libegrpc.so").parent
    run_env = os.environ.copy()
    ld_prev = run_env.get("LD_LIBRARY_PATH", "")
    run_env["LD_LIBRARY_PATH"] = "{}:{}".format(so_dir, ld_prev) if ld_prev else str(so_dir)

    res = subprocess.run(
        [str(bld_dir / "sdk_consumer")],
        env=run_env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert res.returncode == 0, (res.stdout, res.stderr)


def test_pkgconfig_sysroot_shared_and_static_link(installed_prefix, tmp_path):
    """Stages an install via DESTDIR (mirroring Yocto `DESTDIR=${D} install`)
    and verifies `PKG_CONFIG_SYSROOT_DIR` produces single-prefixed -I/-L flags
    (never doubled) and builds/runs both shared and explicit-archive static
    consumers."""
    _, sanitize, cxx, bdir = installed_prefix
    sysroot = tmp_path / "sysroot"
    install_env = os.environ.copy()
    install_env["DESTDIR"] = str(sysroot)
    subprocess.run(
        ["cmake", "--install", bdir],
        env=install_env,
        check=True,
        capture_output=True,
        text=True,
    )

    pc_file = _find_installed_lib(sysroot, "egrpc.pc")
    pc_dir = pc_file.parent
    so_dir = _find_installed_lib(sysroot, "libegrpc.so").parent

    # egrpc.pc must use an absolute prefix (safe with freedesktop pkg-config
    # PKG_CONFIG_SYSROOT_DIR) and must not force protobuf-lite on consumers.
    pc_text = pc_file.read_text(encoding="utf-8")
    assert "protobuf-lite" not in pc_text, pc_text
    assert "${pcfiledir}" not in pc_text, pc_text

    env = os.environ.copy()
    prev_pc = env.get("PKG_CONFIG_PATH", "")
    env["PKG_CONFIG_PATH"] = "{}:{}".format(pc_dir, prev_pc) if prev_pc else str(pc_dir)
    env["PKG_CONFIG_SYSROOT_DIR"] = str(sysroot)

    cflags = subprocess.check_output(
        ["pkg-config", "--cflags", "egrpc"], env=env, text=True
    ).split()
    libs = subprocess.check_output(
        ["pkg-config", "--libs", "egrpc"], env=env, text=True
    ).split()

    # Assert sysroot appears exactly once in -I and -L (never doubled).
    sysroot_str = str(sysroot)
    i_flags = [f for f in cflags if f.startswith("-I")]
    l_flags = [f for f in libs if f.startswith("-L")]
    assert i_flags and l_flags, (cflags, libs)
    for flag in i_flags + l_flags:
        assert flag.count(sysroot_str) == 1, (flag, sysroot_str)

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

    san_flags = ["-fsanitize=" + sanitize, "-fno-omit-frame-pointer"] if sanitize else []

    # Shared link via pkg-config
    out_shared = tmp_path / "pc_shared"
    subprocess.run(
        [
            cxx,
            "-std=c++17",
            *san_flags,
            str(src),
            *cflags,
            *libs,
            "-Wl,-rpath," + str(so_dir),
            "-o",
            str(out_shared),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    res = subprocess.run([str(out_shared)], capture_output=True, text=True, timeout=15)
    assert res.returncode == 0, (res.stdout, res.stderr)

    # Verify `pkg-config --static --libs egrpc` directly (Requires.private +
    # Libs.private) without PKG_CONFIG_SYSROOT_DIR so host openssl/libnghttp2
    # .pc files resolve cleanly.
    host_pc_env = os.environ.copy()
    host_pc_env["PKG_CONFIG_PATH"] = env["PKG_CONFIG_PATH"]
    host_pc_env.pop("PKG_CONFIG_SYSROOT_DIR", None)
    static_pc_libs = subprocess.check_output(
        ["pkg-config", "--static", "--libs", "egrpc"], env=host_pc_env, text=True
    ).split()
    for required_flag in ("-lnghttp2", "-lssl", "-lcrypto", "-pthread"):
        assert required_flag in static_pc_libs, static_pc_libs

    # Static archive link with shared system deps (libssl/libcrypto/libnghttp2
    # linked dynamically — avoids needing transitive static-only libs like
    # libjitterentropy.a / libzstd-dev from OpenSSL 3.5's Libs.private).
    dep_libs = subprocess.check_output(
        ["pkg-config", "--libs", "libnghttp2", "openssl"], env=host_pc_env, text=True
    ).split()
    a_path = _find_installed_lib(sysroot, "libegrpc.a")
    out_static = tmp_path / "pc_static"
    subprocess.run(
        [
            cxx,
            "-std=c++17",
            *san_flags,
            str(src),
            *cflags,
            str(a_path),
            *dep_libs,
            "-pthread",
            "-o",
            str(out_static),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    res = subprocess.run([str(out_static)], capture_output=True, text=True, timeout=15)
    assert res.returncode == 0, (res.stdout, res.stderr)
