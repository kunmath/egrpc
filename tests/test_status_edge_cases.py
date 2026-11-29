"""egrpc status-mapping edge cases against misbehaving-but-legal servers
(design §5.5; PROTOCOL-HTTP2.md / statuscodes.md):

  - response metadata over the 16 KiB SETTINGS_MAX_HEADER_LIST_SIZE limit
    → RESOURCE_EXHAUSTED for that call only (the connection survives);
  - RST_STREAM(NO_ERROR) after response headers, no trailers → INTERNAL;
  - unary OK with zero / two response messages → UNIMPLEMENTED; with two
    messages the server's status otherwise decides (non-OK status → that
    status, no trailers → the deadline);
  - received `-bin` metadata that is not canonical base64 → INTERNAL for
    that call only;
  - full duplex: a server that stops reading and answers a large upload
    early with a trailers-only status is seen promptly, not at the deadline.

Drives ``egrpc_resilience_probe --mode unary_paths`` against the
"edge_cases" / "early_status_no_read" modes of tests/server/h2_test_server.py.
"""

import os
import subprocess

import pytest

from conftest import require_test_binary
from server.h2_test_server import H2TestServer

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

_OK = 0
_INVALID_ARGUMENT = 3
_DEADLINE_EXCEEDED = 4
_RESOURCE_EXHAUSTED = 8
_FAILED_PRECONDITION = 9
_UNIMPLEMENTED = 12
_INTERNAL = 13

_GET_FEATURE = "/routeguide.RouteGuide/GetFeature"

_SANITIZER_MARKERS = (
    "ERROR: AddressSanitizer",
    "ERROR: LeakSanitizer",
    "WARNING: ThreadSanitizer",
    "runtime error:",
)


@pytest.fixture(scope="module")
def probe_bin():
    build_dir = os.environ.get("EGRPC_BUILD_DIR") or os.path.join(_REPO_ROOT, "build")
    path = os.path.join(build_dir, "tests", "integration", "egrpc_resilience_probe")
    require_test_binary(
        path,
        "build the project first: cmake -S . -B build && cmake --build build -j",
    )
    return path


def _run_paths(probe_bin, certs, port, paths, *extra):
    result = subprocess.run(
        [
            probe_bin,
            "--host", "localhost",
            "--port", str(port),
            "--ca", certs.cert,
            "--mode", "unary_paths",
            "--paths", ",".join(paths),
            *extra,
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    msg = "\n--- stdout ---\n{}\n--- stderr ---\n{}".format(result.stdout, result.stderr)
    assert result.returncode == 0, msg
    hits = [m for m in _SANITIZER_MARKERS if m in result.stderr]
    assert not hits, "sanitizer report(s) {}:{}".format(hits, msg)
    kv = {}
    for ln in result.stdout.splitlines():
        if "=" in ln:
            k, v = ln.split("=", 1)
            kv[k] = v
    assert kv.get("DONE") == "1", msg
    return kv, msg


def test_oversized_trailing_metadata_fails_call_not_connection(certs, probe_bin):
    """300 x 3000-byte trailing metadata entries (~900 KB decoded, tiny on
    the wire thanks to HPACK indexing) exceed the advertised 16 KiB limit:
    that call fails RESOURCE_EXHAUSTED locally, and sibling calls on the same
    connection (before and after) still succeed."""
    with H2TestServer(certs.cert, certs.key, mode="edge_cases") as srv:
        kv, msg = _run_paths(
            probe_bin, certs, srv.port,
            [_GET_FEATURE, "/test.Edge/HugeTrailers", _GET_FEATURE],
            "--deadline-ms", "5000",
        )
    assert kv["CALL1_STATUS"] == str(_OK), msg
    assert kv["CALL2_STATUS"] == str(_RESOURCE_EXHAUSTED), msg
    assert kv["CALL2_ORIGIN"] == "local", msg
    assert "metadata" in kv["CALL2_MESSAGE"], msg
    assert kv["CALL3_STATUS"] == str(_OK), msg
    # Same connection throughout: the overflow was contained to its stream.
    assert kv["CALL3_NAME"] == "ok-conn-1", msg
    assert kv["CONNECT_ATTEMPTS"] == "1", msg


def test_rst_stream_no_error_after_headers_is_internal(certs, probe_bin):
    """RST_STREAM(NO_ERROR) after response headers without any grpc-status
    is INTERNAL, not UNKNOWN or OK; the connection stays usable."""
    with H2TestServer(certs.cert, certs.key, mode="edge_cases") as srv:
        kv, msg = _run_paths(
            probe_bin, certs, srv.port,
            ["/test.Edge/RstNoErrorAfterHeaders", _GET_FEATURE],
            "--deadline-ms", "5000",
        )
    assert kv["CALL1_STATUS"] == str(_INTERNAL), msg
    assert kv["CALL2_STATUS"] == str(_OK), msg
    assert kv["CALL2_NAME"] == "ok-conn-1", msg


def test_unary_ok_cardinality_violations_are_unimplemented(certs, probe_bin):
    """grpc-status 0 with zero or with two response messages on a unary call
    → UNIMPLEMENTED (upstream client_unary_call.h)."""
    with H2TestServer(certs.cert, certs.key, mode="edge_cases") as srv:
        kv, msg = _run_paths(
            probe_bin, certs, srv.port,
            ["/test.Edge/OkNoMessage", "/test.Edge/OkTwoMessages", _GET_FEATURE],
            "--deadline-ms", "5000",
        )
    assert kv["CALL1_STATUS"] == str(_UNIMPLEMENTED), msg
    assert kv["CALL1_ORIGIN"] == "local", msg
    assert kv["CALL1_MESSAGE"] == "No message returned for unary request", msg
    assert kv["CALL2_STATUS"] == str(_UNIMPLEMENTED), msg
    assert kv["CALL2_ORIGIN"] == "local", msg
    assert kv["CALL3_STATUS"] == str(_OK), msg


def test_unary_two_messages_surface_the_servers_status(certs, probe_bin):
    """As upstream, a second unary response message does not end the call
    early: the server's status decides. Two messages then a non-OK status
    -> that status; two messages and no trailers at all -> the call waits
    for its deadline (DEADLINE_EXCEEDED). The connection stays usable."""
    with H2TestServer(certs.cert, certs.key, mode="edge_cases") as srv:
        kv, msg = _run_paths(
            probe_bin, certs, srv.port,
            ["/test.Edge/TwoMessagesThenError", "/test.Edge/TwoMessagesNoTrailers",
             _GET_FEATURE],
            "--deadline-ms", "1000",
        )
    assert kv["CALL1_STATUS"] == str(_FAILED_PRECONDITION), msg
    assert kv["CALL1_ORIGIN"] == "server", msg
    assert kv["CALL1_MESSAGE"] == "two then error", msg
    assert kv["CALL2_STATUS"] == str(_DEADLINE_EXCEEDED), msg
    assert kv["CALL2_ORIGIN"] == "local", msg
    assert 900 <= int(kv["CALL2_ELAPSED_MS"]) < 3000, msg
    assert kv["CALL3_STATUS"] == str(_OK), msg
    assert kv["CALL3_NAME"] == "ok-conn-1", msg
    assert kv["CONNECT_ATTEMPTS"] == "1", msg


def test_malformed_bin_metadata_fails_call_internal(certs, probe_bin):
    """`-bin` metadata that is not canonical base64 -- a bad element in a
    comma-joined initial-metadata value, or trailing metadata with nonzero
    unused bits ("AB") -- fails that call INTERNAL locally even though the
    server sent grpc-status 0. Canonical values (padded or not, comma-joined)
    are fine, and the connection stays usable throughout."""
    with H2TestServer(certs.cert, certs.key, mode="edge_cases") as srv:
        kv, msg = _run_paths(
            probe_bin, certs, srv.port,
            ["/test.Edge/BadBinInitial", "/test.Edge/BadBinTrailers",
             "/test.Edge/GoodBin", _GET_FEATURE],
            "--deadline-ms", "5000",
        )
    assert kv["CALL1_STATUS"] == str(_INTERNAL), msg
    assert kv["CALL1_ORIGIN"] == "local", msg
    assert 'illegal base64 encoding in metadata "x-init-bin"' in kv["CALL1_MESSAGE"], msg
    assert kv["CALL2_STATUS"] == str(_INTERNAL), msg
    assert kv["CALL2_ORIGIN"] == "local", msg
    assert 'illegal base64 encoding in metadata "x-trace-bin"' in kv["CALL2_MESSAGE"], msg
    assert kv["CALL3_STATUS"] == str(_OK), msg
    assert kv["CALL3_NAME"] == "ok-conn-1", msg
    assert kv["CALL4_STATUS"] == str(_OK), msg
    assert kv["CALL4_NAME"] == "ok-conn-1", msg
    assert kv["CONNECT_ATTEMPTS"] == "1", msg


def test_full_duplex_early_status_during_blocked_upload(certs, probe_bin):
    """An 8 MiB unary upload into a huge HTTP/2 window but a server that has
    stopped reading: the client's TLS write is stuck on TCP backpressure.
    The server's trailers-only INVALID_ARGUMENT (sent ~200 ms in) must be
    read and complete the call promptly — well before the server resumes
    reading (5 s) and the 10 s deadline."""
    with H2TestServer(certs.cert, certs.key, mode="early_status_no_read") as srv:
        kv, msg = _run_paths(
            probe_bin, certs, srv.port, [_GET_FEATURE],
            "--request-bytes", str(8 * 1024 * 1024),
            "--deadline-ms", "10000",
            "--shutdown-timeout-ms", "1000",
        )
    assert kv["CALL1_STATUS"] == str(_INVALID_ARGUMENT), msg
    assert kv["CALL1_ORIGIN"] == "server", msg
    assert kv["CALL1_MESSAGE"] == "early reject", msg
    elapsed = int(kv["CALL1_ELAPSED_MS"])
    assert 150 <= elapsed < 3000, msg
