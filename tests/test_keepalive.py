"""egrpc keepalive enforcement tests (design §5.2).

Drives the full ChannelImpl (reconnect + backoff) through
``egrpc_resilience_probe`` against multi-connection hyper-h2 server modes and
an unmodified upstream grpcio server.
"""

import os
import subprocess

import pytest

from conftest import require_test_binary

from server.h2_test_server import H2TestServer

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

_OK = 0
_DEADLINE_EXCEEDED = 4


# Sanitizer builds (EGRPC_BUILD_DIR=build-asan/-tsan): UBSan recovers by
# default (exit 0), so any report on stderr fails the test explicitly.
_SANITIZER_MARKERS = (
    "ERROR: AddressSanitizer",
    "ERROR: LeakSanitizer",
    "WARNING: ThreadSanitizer",
    "runtime error:",
)


def _assert_no_sanitizer_reports(stderr):
    hits = [m for m in _SANITIZER_MARKERS if m in stderr]
    assert not hits, "sanitizer report(s) {}:\n{}".format(hits, stderr)


@pytest.fixture(scope="session")
def resilience_probe_bin():
    """Absolute path to the compiled egrpc_resilience_probe binary."""
    build_dir = os.environ.get("EGRPC_BUILD_DIR") or os.path.join(
        _REPO_ROOT, "build"
    )
    path = os.path.join(build_dir, "tests", "integration", "egrpc_resilience_probe")
    require_test_binary(
        path,
        "build the project first: cmake -S . -B build && cmake --build build -j",
    )
    return path


def _run_resilience(probe_bin, certs, port, mode, *extra_args):
    result = subprocess.run(
        [
            probe_bin,
            "--host", "localhost",
            "--port", str(port),
            "--ca", certs.cert,
            "--mode", mode,
            *extra_args,
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    msg = "\n--- stdout ---\n{}\n--- stderr ---\n{}".format(
        result.stdout, result.stderr
    )
    assert result.returncode == 0, msg
    _assert_no_sanitizer_reports(result.stderr)
    kv = {}
    for ln in result.stdout.splitlines():
        if "=" in ln:
            k, v = ln.split("=", 1)
            kv[k] = v
    assert kv.get("DONE") == "1", msg
    return result, kv, msg


def test_channel_keepalive_idle_blackhole_reconnects(certs, resilience_probe_bin):
    """Zero calls in flight, the peer blackholes: keepalive (200 ms + 400 ms
    timeout, idle pings opted in) declares the connection dead and tears it
    down on its own. Losing a READY connection leaves the channel IDLE
    (gRFC A62) -- no reconnect until a call needs one -- and the next call
    reconnects at once and succeeds on connection 2."""
    with H2TestServer(
        certs.cert, certs.key, mode="blackhole_after_first_rpc"
    ) as srv:
        result, kv, msg = _run_resilience(
            resilience_probe_bin, certs, srv.port, "keepalive_idle_reconnect",
            "--keepalive-time-ms", "200",
            "--keepalive-timeout-ms", "400",
            # Idle pings are opt-in (default off, like upstream clients).
            "--permit-without-calls", "1",
            "--initial-backoff-ms", "150",
            "--max-backoff-ms", "500",
            "--wait-ms", "2500",
            "--deadline-ms", "5000",
        )
        conns = srv.wait_for_connections(2, timeout=2.0)
        conn1 = srv.wait_for_conn_closed(1, timeout=2.0)

    assert kv["CALL1_STATUS"] == str(_OK), msg
    assert kv["CALL1_NAME"] == "ok-conn-1", msg
    # The dead connection was detected and dropped before call 2, without
    # a background reconnect (nothing was queued).
    assert kv["CONNECT_ATTEMPTS_BEFORE_CALL2"] == "1", msg
    assert kv["STATE_BEFORE_CALL2"] == "IDLE", msg
    assert kv["CALL2_STATUS"] == str(_OK), msg
    assert kv["CALL2_NAME"] == "ok-conn-2", msg
    assert kv["CONNECT_ATTEMPTS"] == "2", msg

    assert len(conns) == 2, conns
    # The idle connection was probed (unanswered PING) and then torn down by
    # the client, not left hanging -- before connection 2 was opened.
    assert conn1 is not None, conns
    assert len(conn1["pings"]) >= 1, conn1
    assert conn1["pings"][0] < conns[1]["accepted"], conns
    assert conn1["closed"] < conns[1]["accepted"], conns
    # Call 2 went over connection 2 only.
    assert len(conn1["requests"]) == 1, conn1
    assert len(conns[1]["requests"]) == 1, conns


def test_channel_goaway_too_many_pings_doubles_keepalive_and_reconnects(
    certs, resilience_probe_bin
):
    """GOAWAY(ENHANCE_YOUR_CALM, "too_many_pings"): the channel doubles its
    effective keepalive_time (250 -> 500 ms), warns on stderr, reconnects
    (for call 2: the drained connection leaves it IDLE, gRFC A62), and
    connection 2 sees PINGs at the doubled spacing while idle."""
    with H2TestServer(
        certs.cert, certs.key, mode="goaway_too_many_pings_then_ok"
    ) as srv:
        result, kv, msg = _run_resilience(
            resilience_probe_bin, certs, srv.port, "keepalive_too_many_pings",
            "--keepalive-time-ms", "250",
            "--keepalive-timeout-ms", "600",
            "--permit-without-calls", "1",
            "--initial-backoff-ms", "150",
            "--max-backoff-ms", "500",
            "--wait-ms", "3000",
            "--post-wait-ms", "2000",
            "--deadline-ms", "5000",
        )
        conns = srv.wait_for_connections(2, timeout=2.0)

    assert kv["CALL1_STATUS"] == str(_OK), msg
    assert kv["INITIAL_KEEPALIVE_MS"] == "250", msg
    assert kv["EFFECTIVE_KEEPALIVE_MS"] == "500", msg
    assert "too_many_pings" in result.stderr, msg
    assert "doubling keepalive_time from 250 ms to 500 ms" in result.stderr, msg
    assert kv["CALL2_STATUS"] == str(_OK), msg
    assert kv["CALL2_NAME"] == "ok-conn-2", msg
    # Exactly one replacement: no further GOAWAY storm on connection 2.
    assert kv["CONNECT_ATTEMPTS"] == "2", msg

    assert len(conns) == 2, conns
    c1, c2 = conns
    assert c1["goaway_sent"] is not None and len(c1["pings"]) >= 1, c1
    pings = c2["pings"]
    assert len(pings) >= 2, c2
    gaps_ms = [(b - a) * 1000.0 for a, b in zip(pings, pings[1:])]
    # Doubled interval: >= 500 ms nominal (old 250 ms spacing would fail),
    # upper bound generous for sanitizer builds.
    assert all(450 <= g <= 3000 for g in gaps_ms), gaps_ms
    first_after_ready_ms = (pings[0] - c2["remote_settings"]) * 1000.0
    assert first_after_ready_ms >= 450, (first_after_ready_ms, c2)


# --- Idle keepalive vs an unmodified upstream server (§5.2) --------------------
#
# Strictest realistic upstream enforcement: idle pings not permitted, the
# default 5 min minimum ping interval, and GOAWAY(ENHANCE_YOUR_CALM,
# "too_many_pings") after a single extra strike.
_STRICT_SERVER_OPTIONS = [
    ("grpc.keepalive_permit_without_calls", 0),
    ("grpc.http2.max_ping_strikes", 1),
]


def _run_idle_keepalive_vs_upstream(certs, resilience_probe_bin, *extra):
    from server.route_guide_server import RouteGuideTestServer

    with RouteGuideTestServer(
        certs.cert, certs.key, server_options=_STRICT_SERVER_OPTIONS
    ) as srv:
        result, kv, msg = _run_resilience(
            resilience_probe_bin, certs, srv.port, "keepalive_too_many_pings",
            "--keepalive-time-ms", "200",
            "--keepalive-timeout-ms", "1000",
            "--initial-backoff-ms", "150",
            "--max-backoff-ms", "500",
            "--wait-ms", "1500",
            "--deadline-ms", "5000",
            *extra,
        )
        peers = srv.peers
    return result, kv, msg + "\npeers: {}".format(peers), peers


def test_idle_keepalive_default_is_safe_against_upstream_server(
    certs, resilience_probe_bin
):
    """Default keepalive_permit_without_calls=false with an aggressive 200 ms
    keepalive_time: one call, 1.5 s idle, another call. The idle connection
    is never pinged, so the strict server never GOAWAYs it: both calls
    succeed over the single original connection."""
    result, kv, msg, peers = _run_idle_keepalive_vs_upstream(certs, resilience_probe_bin)
    assert kv["CALL1_STATUS"] == str(_OK), msg
    assert kv["CALL2_STATUS"] == str(_OK), msg
    assert kv["EFFECTIVE_KEEPALIVE_MS"] == "200", msg
    assert kv["CONNECT_ATTEMPTS"] == "1", msg
    assert "too_many_pings" not in result.stderr, msg
    assert "enhance_your_calm" not in result.stderr.lower(), msg
    assert len(peers) == 1, msg


def test_idle_keepalive_opt_in_trips_strict_upstream_server(
    certs, resilience_probe_bin
):
    """Control for the test above (proves the server setup is strict): with
    idle pings opted in, the same scenario draws GOAWAY(too_many_pings), the
    channel doubles keepalive_time and reconnects, and call 2 still succeeds."""
    result, kv, msg, _ = _run_idle_keepalive_vs_upstream(
        certs, resilience_probe_bin, "--permit-without-calls", "1"
    )
    assert kv["CALL1_STATUS"] == str(_OK), msg
    assert kv["CALL2_STATUS"] == str(_OK), msg
    assert "too_many_pings" in result.stderr, msg
    assert int(kv["EFFECTIVE_KEEPALIVE_MS"]) >= 400, msg
    assert int(kv["CONNECT_ATTEMPTS"]) >= 2, msg


def _run_ping_outlives_call(certs, probe_bin, keepalive_time_ms):
    # shutdown_blackhole: the first request gets initial :status 200 headers,
    # then the peer goes dead (no reads, no writes -- PINGs are never acked).
    with H2TestServer(certs.cert, certs.key, mode="shutdown_blackhole") as srv:
        return _run_resilience(
            probe_bin, certs, srv.port, "keepalive_idle_reconnect",
            "--keepalive-time-ms", str(keepalive_time_ms),
            "--keepalive-timeout-ms", "500",
            # Default: no idle pings -- the no-streams gate is in force.
            "--permit-without-calls", "0",
            "--deadline-ms", "450",
            "--wait-ms", "1500",
            "--shutdown-timeout-ms", "500",
        )


def test_outstanding_ping_detects_dead_peer_after_call_ends(certs, resilience_probe_bin):
    """The peer stops responding mid-call. A keepalive PING goes out during
    the call (150 ms after the last read), then the call ends locally at its
    450 ms deadline, leaving no streams. The unanswered PING keeps its
    watchdog anyway: the connection is declared dead ~500 ms after the PING
    (with no further calls) and the channel goes IDLE -- instead of sitting
    READY on a dead connection until the next call."""
    _, kv, msg = _run_ping_outlives_call(certs, resilience_probe_bin, 150)
    assert kv["CALL1_STATUS"] == str(_DEADLINE_EXCEEDED), msg
    assert kv["STATE_BEFORE_CALL2"] == "IDLE", msg
    # Detected without a reconnect: nothing was queued.
    assert kv["CONNECT_ATTEMPTS_BEFORE_CALL2"] == "1", msg


def test_no_ping_in_flight_when_call_ends_keeps_idle_connection(certs, resilience_probe_bin):
    """Control: keepalive_time (2 s) exceeds the call, so no PING is in flight
    when it ends; without permit_without_calls the idle connection is never
    probed and stays READY (the no-streams gate)."""
    _, kv, msg = _run_ping_outlives_call(certs, resilience_probe_bin, 2000)
    assert kv["CALL1_STATUS"] == str(_DEADLINE_EXCEEDED), msg
    assert kv["STATE_BEFORE_CALL2"] == "READY", msg
    assert kv["CONNECT_ATTEMPTS_BEFORE_CALL2"] == "1", msg
