"""egrpc M6 acceptance (design §4.2, §4.4, §5.3, §4.6 prerequisite, §8/M6):
reconnect with backoff, wait-for-ready admission, anti-flap backoff vs
READY-stability reset, GOAWAY drain & replace, and call failure origin.

Drives ``egrpc_resilience_probe`` (tests/integration/resilience_probe_main.cc)
against the multi-connection modes of the hyper-h2 test server
(tests/server/h2_test_server.py). All channel timings are test-sized
(150 ms initial backoff, 400 ms GOAWAY drain, ...) and every timing bound
leaves wide headroom for ASan/UBSan/TSan builds (EGRPC_BUILD_DIR=build-asan /
build-tsan), where execution is several times slower.
"""

import codecs
import os
import select
import socket
import subprocess
import threading
import time

import pytest

from conftest import require_test_binary
from server.h2_test_server import H2TestServer
from server.route_guide_server import RouteGuideTestServer
from server.tls_test_server import TlsTestServer

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_PROBE_TIMEOUT_S = 30

_OK = 0
_CANCELLED = 1
_DEADLINE_EXCEEDED = 4
_UNAVAILABLE = 14
_H2_CANCEL = 0x8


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


@pytest.fixture(scope="module")
def probe_bin():
    build_dir = os.environ.get("EGRPC_BUILD_DIR") or os.path.join(_REPO_ROOT, "build")
    path = os.path.join(build_dir, "tests", "integration", "egrpc_resilience_probe")
    require_test_binary(
        path,
        "build the project first: cmake -S . -B build && cmake --build build -j",
    )
    return path


def _probe_cmd(probe_bin, certs, port, mode, *extra_args):
    return [
        probe_bin,
        "--host", "localhost",
        "--port", str(port),
        "--ca", certs.cert,
        "--mode", mode,
        *extra_args,
    ]


def _run_probe(probe_bin, certs, port, mode, *extra_args):
    return subprocess.run(
        _probe_cmd(probe_bin, certs, port, mode, *extra_args),
        capture_output=True,
        text=True,
        timeout=_PROBE_TIMEOUT_S,
    )


def _kv(stdout):
    kv = {}
    for ln in stdout.splitlines():
        if "=" in ln and " " not in ln.split("=", 1)[0]:
            k, v = ln.split("=", 1)
            kv[k] = v
    return kv


def _fail_msg(result):
    return "\n--- stdout ---\n{}\n--- stderr ---\n{}".format(
        result.stdout, result.stderr
    )


def _checked(result):
    """Asserts a clean run to completion and returns the KEY=VALUE map."""
    assert result.returncode == 0, _fail_msg(result)
    _assert_no_sanitizer_reports(result.stderr)
    kv = _kv(result.stdout)
    assert kv.get("DONE") == "1", _fail_msg(result)
    return kv


def _read_lines_until(proc, predicate, timeout_s, acc=None):
    """Reads ``proc``'s stdout until a complete line satisfies ``predicate``.

    Never blocks past ``timeout_s``: waits with select() on the raw pipe fd and
    reads whatever bytes are available with os.read(), so a probe that wedges
    without printing (or without a trailing newline) cannot hang the suite.
    ``acc`` is an optional list of already-read text chunks to continue from.

    Returns all stdout text read so far (it may extend past the matching
    line; callers must prepend it to anything read later, e.g. by
    ``proc.communicate()``). On timeout or EOF without a match, kills and
    reaps ``proc`` and raises AssertionError carrying the captured stdout and
    stderr. Only use on a Popen whose stdout has not been read through its
    buffered file object.
    """
    acc = [] if acc is None else acc
    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    fd = proc.stdout.fileno()
    deadline = time.monotonic() + timeout_s
    scanned = 0  # chars of "".join(acc) already split into complete lines
    eof = False
    while True:
        text = "".join(acc)
        while True:
            nl = text.find("\n", scanned)
            if nl < 0:
                break
            line = text[scanned:nl + 1]
            scanned = nl + 1
            if predicate(line):
                return text
        remaining = deadline - time.monotonic()
        if eof or remaining <= 0:
            break
        ready, _, _ = select.select([fd], [], [], remaining)
        if not ready:
            continue  # loop re-checks the deadline
        chunk = os.read(fd, 65536)
        if not chunk:
            eof = True
            acc.append(decoder.decode(b"", final=True))
            continue
        acc.append(decoder.decode(chunk))

    reason = "EOF" if eof else "timeout after {:.1f}s".format(timeout_s)
    if proc.poll() is None:
        proc.kill()
    try:
        rest, err = proc.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        rest, err = "", "<stderr unavailable: probe did not exit after kill>"
    raise AssertionError(
        "probe output never matched ({})\n--- stdout ---\n{}{}\n--- stderr ---\n{}".format(
            reason, "".join(acc), rest or "", err or ""
        )
    )


def _reserve_port():
    """A free 127.0.0.1 port with nothing listening on it (bound then closed)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


# --- Reconnect ----------------------------------------------------------------


def test_reconnect_after_server_drop(certs, probe_bin):
    """Connection dropped mid-call: the in-flight call fails UNAVAILABLE with a
    local origin, the channel reconnects, and a wait-for-ready call succeeds
    on connection 2."""
    with H2TestServer(certs.cert, certs.key, mode="drop_first_then_ok") as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "reconnect_after_drop",
            "--initial-backoff-ms", "150",
            "--max-backoff-ms", "500",
            "--deadline-ms", "5000",
        )
        conns = srv.wait_for_connections(2, timeout=2.0)

    kv = _checked(result)
    assert kv["CALL1_STATUS"] == str(_UNAVAILABLE), _fail_msg(result)
    assert kv["CALL1_ORIGIN"] == "local", _fail_msg(result)
    assert kv["CALL2_STATUS"] == str(_OK), _fail_msg(result)
    assert kv["CALL2_ORIGIN"] == "server", _fail_msg(result)
    # Served by the replacement connection, not the dropped one.
    assert kv["CALL2_NAME"] == "ok-conn-2", _fail_msg(result)
    assert kv["CONNECT_ATTEMPTS"] == "2", _fail_msg(result)
    assert len(conns) == 2, conns
    assert len(conns[0]["requests"]) == 1 and len(conns[1]["requests"]) == 1, conns


def test_reconnect_after_server_restart(certs, probe_bin):
    """The server process goes away entirely and comes back on the same port.
    gRFC A62: losing the READY connection moves the channel to IDLE (no
    background reconnect storm against the dead server while no calls are
    queued); the next call reconnects at once and succeeds on the restarted
    server."""
    port = _reserve_port()
    srv = H2TestServer(certs.cert, certs.key, mode="multi_conn_ok", port=port).start()
    proc = subprocess.Popen(
        _probe_cmd(
            probe_bin, certs, port, "reconnect_after_restart",
            "--initial-backoff-ms", "150",
            "--max-backoff-ms", "400",
            "--deadline-ms", "10000",
        ),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    srv2 = None
    first_out = ""
    try:
        first_out = _read_lines_until(
            proc, lambda ln: ln.startswith("READY_FOR_RESTART="), _PROBE_TIMEOUT_S
        )
        first = _kv(first_out)
        assert first.get("READY_FOR_RESTART") == "1", first_out
        assert first["CALL1_STATUS"] == str(_OK), first_out
        assert first["CALL1_NAME"] == "ok-conn-1", first_out

        # Kill server 1 (closes the live connection), stay down long enough
        # for at least one refused reconnect, then restart on the same port.
        srv.stop()
        time.sleep(0.6)
        srv2 = H2TestServer(
            certs.cert, certs.key, mode="multi_conn_ok", port=port
        ).start()
        out, err = proc.communicate("go\n", timeout=_PROBE_TIMEOUT_S)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()
        srv.stop()
        if srv2 is not None:
            srv2.stop()

    full_out = first_out + out
    msg = "\n--- stdout ---\n{}\n--- stderr ---\n{}".format(full_out, err)
    assert proc.returncode == 0, msg
    _assert_no_sanitizer_reports(err)
    kv = _kv(full_out)
    assert kv.get("DONE") == "1", msg
    assert kv["CALL2_STATUS"] == str(_OK), msg
    # First connection on the restarted server.
    assert kv["CALL2_NAME"] == "ok-conn-1", msg
    # Lost READY connection -> IDLE, and it stayed idle while the server was
    # down: no attempts were made without a call to serve.
    assert kv["STATE_BEFORE_CALL2"] == "IDLE", msg
    assert kv["CONNECT_ATTEMPTS_BEFORE_CALL2"] == "1", msg
    # Initial connect + one immediate reconnect for call 2.
    assert kv["CONNECT_ATTEMPTS"] == "2", msg
    assert len(srv2.connections) == 1, srv2.connections


# --- Wait-for-ready admission (§4.4) ------------------------------------------


def test_wait_for_ready_admission_matrix(certs, probe_bin):
    """In TRANSIENT_FAILURE: fail-fast fails immediately; wait-for-ready
    queues and honors its deadline and TryCancel (both local origin)."""
    port = _reserve_port()  # nothing listens: every connect is refused
    result = _run_probe(
        probe_bin, certs, port, "wait_for_ready_matrix",
        # Long backoff keeps the channel in TRANSIENT_FAILURE throughout.
        "--initial-backoff-ms", "5000",
        "--max-backoff-ms", "5000",
        "--deadline-ms", "400",
        "--cancel-after-ms", "150",
    )
    kv = _checked(result)

    assert kv["CALL1_STATUS"] == str(_UNAVAILABLE), _fail_msg(result)
    assert kv["CALL1_ORIGIN"] == "local", _fail_msg(result)
    assert kv["STATE_AFTER_CALL1"] == "TRANSIENT_FAILURE", _fail_msg(result)

    assert kv["FF_STATUS"] == str(_UNAVAILABLE), _fail_msg(result)
    assert kv["FF_ORIGIN"] == "local", _fail_msg(result)
    # Immediate: no queueing behind the 5 s backoff.
    assert int(kv["FF_ELAPSED_MS"]) < 250, _fail_msg(result)

    assert kv["WFR_DEADLINE_STATUS"] == str(_DEADLINE_EXCEEDED), _fail_msg(result)
    assert kv["WFR_DEADLINE_ORIGIN"] == "local", _fail_msg(result)
    wd = int(kv["WFR_DEADLINE_ELAPSED_MS"])
    assert 380 <= wd <= 2000, _fail_msg(result)

    assert kv["WFR_CANCEL_STATUS"] == str(_CANCELLED), _fail_msg(result)
    assert kv["WFR_CANCEL_ORIGIN"] == "local", _fail_msg(result)
    wc = int(kv["WFR_CANCEL_ELAPSED_MS"])
    assert 140 <= wc <= 1500, _fail_msg(result)

    # Still backing off: only the initial attempt was made.
    assert kv["STATE_AT_END"] == "TRANSIENT_FAILURE", _fail_msg(result)
    assert kv["CONNECT_ATTEMPTS"] == "1", _fail_msg(result)


def test_wait_for_ready_waits_for_late_server(certs, probe_bin):
    """A wait-for-ready call issued before the server binds rides through
    refused connects + backoff and succeeds once the server comes up."""
    port = _reserve_port()
    proc = subprocess.Popen(
        _probe_cmd(
            probe_bin, certs, port, "wait_for_ready_late_server",
            "--initial-backoff-ms", "150",
            "--max-backoff-ms", "300",
            "--deadline-ms", "10000",
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    srv = None
    head = ""
    try:
        # Deterministic: the probe reports once a connect has been attempted
        # and refused (channel in TRANSIENT_FAILURE) — only then bind.
        head = _read_lines_until(
            proc, lambda ln: ln.startswith("CONNECT_ATTEMPTED="), _PROBE_TIMEOUT_S
        )
        assert _kv(head).get("CONNECT_ATTEMPTED") == "1", head
        srv = H2TestServer(certs.cert, certs.key, mode="multi_conn_ok", port=port).start()
        out, err = proc.communicate(timeout=_PROBE_TIMEOUT_S)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()
        if srv is not None:
            srv.stop()

    out = head + out
    msg = "\n--- stdout ---\n{}\n--- stderr ---\n{}".format(out, err)
    assert proc.returncode == 0, msg
    _assert_no_sanitizer_reports(err)
    kv = _kv(out)
    assert kv.get("DONE") == "1", msg
    assert kv["STATUS"] == str(_OK), msg
    assert kv["ORIGIN"] == "server", msg
    assert kv["NAME"] == "ok-conn-1", msg
    # >= 2 attempts: at least one refused connect before the server bound,
    # i.e. the call genuinely waited through TRANSIENT_FAILURE.
    assert int(kv["CONNECT_ATTEMPTS"]) >= 2, msg


def test_shim_wait_for_ready_and_channel_args_reconnect(certs, probe_bin):
    """End to end through the unmodified generated stub: GRPC_ARG_*_RECONNECT_
    BACKOFF_MS channel args + ClientContext::set_wait_for_ready(true). After
    the READY connection is lost (gRFC A62) the channel is IDLE, not in
    backoff, so even a fail-fast call reconnects at once and succeeds."""
    with H2TestServer(certs.cert, certs.key, mode="drop_first_then_ok") as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "shim_wait_for_ready_reconnect",
            # Long enough (even with the shim's default ±20 % jitter) that a
            # fail-fast call waiting out a backoff would be clearly visible.
            "--initial-backoff-ms", "1000",
            "--max-backoff-ms", "1000",
            "--connect-timeout-ms", "5000",
            "--deadline-ms", "10000",
        )
        conns = srv.wait_for_connections(2, timeout=2.0)

    kv = _checked(result)
    assert kv["CALL1_STATUS"] == str(_UNAVAILABLE), _fail_msg(result)
    assert kv["CALL1_LOCAL"] == "1", _fail_msg(result)
    # Fail-fast after losing a READY connection: reconnects immediately (no
    # 1 s backoff consumed) and is served by connection 2.
    assert kv["CALLFF_STATUS"] == str(_OK), _fail_msg(result)
    assert kv["CALLFF_LOCAL"] == "0", _fail_msg(result)
    assert kv["CALLFF_NAME"] == "ok-conn-2", _fail_msg(result)
    assert int(kv["CALLFF_ELAPSED_MS"]) < 500, _fail_msg(result)
    # set_wait_for_ready(true) waits out the backoff and succeeds.
    assert kv["CALL2_STATUS"] == str(_OK), _fail_msg(result)
    assert kv["CALL2_LOCAL"] == "0", _fail_msg(result)
    assert kv["CALL2_NAME"] == "ok-conn-2", _fail_msg(result)
    assert len(conns) == 2, conns


# --- Backoff: anti-flap vs READY-stability reset (§5.3) ------------------------


class _ScriptedFrontend:
    """127.0.0.1 TCP listener that scripts each accepted connection.

    ``script[i]`` is the action for connection i+1 (``default`` once the
    script is exhausted):
      - "reject": send an HTTP/1.1 400 and close at once -- the client's TLS
        handshake fails, i.e. a *failed connection attempt*.
      - "hold": accept and stay silent until stop() -- a peer that never
        speaks TLS (connect attempt hangs).
      - "hold_then_close": stay silent for ``hold_ms``, then close -- an
        attempt that fails after a known time.
      - "proxy": forward bytes to ``backend_port`` (a real TLS h2 server) for
        ``hold_ms``, then close both sides -- an established READY
        connection that is then lost. With ``delay_ms`` the proxy first
        sits on the client's bytes that long (a slow but working path).
    Records per-connection {"action", "accepted", "closed"} (monotonic s).
    """

    def __init__(self, script=(), default="reject", backend_port=None, hold_ms=0,
                 delay_ms=0):
        self._script = list(script)
        self._default = default
        self._backend_port = backend_port
        self._hold_s = hold_ms / 1000.0
        self._delay_s = delay_ms / 1000.0
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self._sock.settimeout(0.05)
        self.port = self._sock.getsockname()[1]
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._conns = []
        self._threads = []
        self._thread = threading.Thread(target=self._loop, daemon=True)

    @property
    def connections(self):
        with self._lock:
            return [dict(c) for c in self._conns]

    @property
    def accepted(self):
        with self._lock:
            return len(self._conns)

    def _loop(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self._lock:
                idx = len(self._conns)
                action = self._script[idx] if idx < len(self._script) else self._default
                rec = {"action": action, "accepted": time.monotonic(), "closed": None}
                self._conns.append(rec)
            t = threading.Thread(target=self._serve, args=(conn, action, rec), daemon=True)
            self._threads.append(t)
            t.start()

    def _close(self, rec, *socks):
        with self._lock:
            if rec["closed"] is None:
                rec["closed"] = time.monotonic()
        for sk in socks:
            try:
                sk.close()
            except OSError:
                pass

    def _serve(self, conn, action, rec):
        if action == "reject":
            try:
                conn.sendall(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
            except OSError:
                pass
            self._close(rec, conn)
        elif action == "hold":
            self._stop.wait()
            self._close(rec, conn)
        elif action == "hold_then_close":
            self._stop.wait(self._hold_s)
            self._close(rec, conn)
        elif action == "proxy":
            deadline = time.monotonic() + self._hold_s
            if self._delay_s > 0 and self._stop.wait(self._delay_s):
                self._close(rec, conn)
                return
            try:
                upstream = socket.create_connection(("127.0.0.1", self._backend_port), timeout=2.0)
            except OSError:
                self._close(rec, conn)
                return
            peers = {conn: upstream, upstream: conn}
            try:
                while not self._stop.is_set():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    ready, _, _ = select.select(list(peers), [], [], min(remaining, 0.05))
                    done = False
                    for sk in ready:
                        data = sk.recv(65536)
                        if not data:
                            done = True
                            break
                        peers[sk].sendall(data)
                    if done:
                        break
            except OSError:
                pass
            self._close(rec, conn, upstream)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join(timeout=5.0)
        for t in self._threads:
            t.join(timeout=5.0)
        self._sock.close()


def _gaps_ms(times):
    return [(b - a) * 1000.0 for a, b in zip(times, times[1:])]


def test_no_reconnect_storm_when_ready_connections_flap(certs, probe_bin):
    """A server that completes the handshake + SETTINGS and then closes each
    connection (~50 ms READY) must not drive reconnects on its own: losing a
    READY connection leaves the channel IDLE until a call needs it (gRFC
    A62), so connections never outnumber the calls issued."""
    # One call, then 2.5 s idle: exactly one connection.
    with H2TestServer(
        certs.cert, certs.key, mode="flap_ready_drop", hold_ms=50
    ) as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "backoff_observe",
            "--initial-backoff-ms", "150",
            "--max-backoff-ms", "10000",
            "--jitter", "0",
            "--ready-stability-ms", "5000",
            "--wait-ms", "2500",
            "--deadline-ms", "2000",
        )
        closed1 = srv.wait_for_conn_closed(1, timeout=2.0)
        conns = srv.connections
    kv = _checked(result)
    assert closed1 is not None, conns
    assert kv["CONNECT_ATTEMPTS"] == "1", _fail_msg(result)
    assert len(conns) == 1, (conns, _fail_msg(result))

    # Calls 300 ms apart for 2 s: one (immediate) reconnect per call at most.
    with H2TestServer(
        certs.cert, certs.key, mode="flap_ready_drop", hold_ms=50
    ) as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "call_loop",
            "--initial-backoff-ms", "150",
            "--max-backoff-ms", "10000",
            "--jitter", "0",
            "--ready-stability-ms", "5000",
            "--gap-ms", "300",
            "--wait-ms", "2000",
            "--deadline-ms", "2000",
        )
        conns = srv.connections
    kv = _checked(result)
    calls = int(kv["CALLS"])
    assert calls >= 3, _fail_msg(result)
    assert int(kv["CONNECT_ATTEMPTS"]) <= calls, _fail_msg(result)
    assert len(conns) <= calls, (len(conns), _fail_msg(result))


def _run_flap_scenario(certs, probe_bin, hold_ms, ready_stability_ms):
    """3 failed attempts, one READY connection held ``hold_ms`` (proxied to a
    real h2 server) then lost, 2 more failed attempts, then healthy. A
    wait-for-ready call loop keeps a call queued throughout."""
    with H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as backend, \
            _ScriptedFrontend(
                script=["reject"] * 3 + ["proxy"] + ["reject"] * 2,
                default="proxy", backend_port=backend.port, hold_ms=hold_ms,
            ) as front:
        result = _run_probe(
            probe_bin, certs, front.port, "call_loop",
            # IP literal: getaddrinfo time (first lookup of "localhost" can
            # take tens of ms) counts toward the attempt and would skew the
            # accept-to-accept gaps (the next attempt is timed from the
            # previous attempt's start).
            "--host", "127.0.0.1",
            "--wait-for-ready", "1",
            "--gap-ms", "20",
            "--initial-backoff-ms", "150",
            "--max-backoff-ms", "10000",
            "--multiplier", "1.6",
            "--jitter", "0",
            "--connect-timeout-ms", "2000",
            "--ready-stability-ms", str(ready_stability_ms),
            "--wait-ms", "3000",
            "--deadline-ms", "5000",
        )
        conns = front.connections
    kv = _checked(result)
    assert len(conns) >= 6, (conns, _fail_msg(result))
    assert [c["action"] for c in conns[:6]] == ["reject"] * 3 + ["proxy"] + ["reject"] * 2
    accepted = [c["accepted"] for c in conns]
    msg = "accept gaps (ms): {} proxy READY->reconnect: {:.0f} ms{}".format(
        _gaps_ms(accepted[:7]),
        (accepted[4] - conns[3]["closed"]) * 1000.0,
        _fail_msg(result),
    )
    return kv, conns, accepted, msg


def _assert_failed_attempt_growth(accepted, msg):
    # Consecutive failed attempts: 150, 240, 384 ms (1.6x, jitter 0), measured
    # attempt start to attempt start. Timers never fire early, but the
    # server-side accept timestamps carry a few ms of connect/scheduling
    # skew each, hence the 15 % slack on the lower bounds.
    g = _gaps_ms(accepted[:4])
    assert g[0] >= 127, msg
    assert g[1] >= 204, msg
    assert g[2] >= 326, msg
    assert g[1] > g[0] + 45, msg
    assert g[2] > g[1] + 70, msg


def test_backoff_anti_flap_growth_vs_ready_stability_reset(certs, probe_bin):
    # Part A — anti-flap: the READY connection lasts ~100 ms, far below the
    # 5 s ready_stability_threshold. Losing it reconnects at once (no backoff
    # consumed), and the failed attempts that follow continue the growth
    # (attempt 4 -> 614 ms) instead of restarting from 150 ms.
    kv, conns, accepted, msg = _run_flap_scenario(
        certs, probe_bin, hold_ms=100, ready_stability_ms=5000
    )
    _assert_failed_attempt_growth(accepted, msg)
    assert (accepted[4] - conns[3]["closed"]) * 1000.0 < 300, msg
    gap_after_flap = (accepted[5] - accepted[4]) * 1000.0
    assert gap_after_flap >= 520, msg
    assert int(kv["OK_CALLS"]) >= 1, msg

    # Part B — stability reset: the READY connection holds ~450 ms, above the
    # 250 ms threshold, so the backoff restarts from initial (150 ms; it
    # would be 614 ms without the reset).
    kv, conns, accepted, msg = _run_flap_scenario(
        certs, probe_bin, hold_ms=450, ready_stability_ms=250
    )
    _assert_failed_attempt_growth(accepted, msg)
    assert (accepted[4] - conns[3]["closed"]) * 1000.0 < 300, msg
    gap_after_stable = (accepted[5] - accepted[4]) * 1000.0
    assert 127 <= gap_after_stable < 330, msg
    if len(accepted) >= 7:
        # ... and grows again from there (240 ms).
        assert (accepted[6] - accepted[5]) * 1000.0 >= 204, msg
    assert int(kv["OK_CALLS"]) >= 1, msg


def test_reconnect_delay_measured_from_attempt_start(certs, probe_bin):
    """Each failed attempt takes ~250 ms (the peer accepts, stays silent,
    then closes). With a constant 600 ms backoff the next attempt starts
    600 ms after the previous one *started* (connection-backoff.md), not
    600 ms after it failed (which would be ~850 ms)."""
    with _ScriptedFrontend(default="hold_then_close", hold_ms=250) as front:
        result = _run_probe(
            probe_bin, certs, front.port, "backoff_observe",
            "--host", "127.0.0.1",
            "--initial-backoff-ms", "600",
            "--max-backoff-ms", "600",
            "--multiplier", "1.0",
            "--jitter", "0",
            "--connect-timeout-ms", "2000",
            "--wait-ms", "2200",
            "--deadline-ms", "2000",
        )
        conns = front.connections
    kv = _checked(result)
    accepted = [c["accepted"] for c in conns]
    msg = "accept gaps (ms): {}{}".format(_gaps_ms(accepted), _fail_msg(result))
    assert kv["CALL1_STATUS"] == str(_UNAVAILABLE), msg
    assert len(accepted) >= 3, msg
    for g in _gaps_ms(accepted[:4]):
        assert 520 <= g < 780, msg


# --- GOAWAY drain & replace (§4.2) ---------------------------------------------


def test_goaway_split_drain_and_replace(certs, probe_bin):
    """GOAWAY(NO_ERROR, last_stream_id=1) with streams 1 and 3 open: stream 1
    drains to OK, stream 3 fails UNAVAILABLE immediately, and the connection is
    replaced for subsequent calls."""
    drain_delay_ms = 300
    with H2TestServer(
        certs.cert, certs.key, mode="goaway_split_drain", drain_delay_ms=drain_delay_ms
    ) as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "goaway_split_drain",
            "--initial-backoff-ms", "150",
            "--goaway-drain-ms", "5000",
            "--deadline-ms", "5000",
        )
        conns = srv.wait_for_connections(2, timeout=2.0)

    kv = _checked(result)
    assert kv["CALL1_STATUS"] == str(_OK), _fail_msg(result)
    assert kv["CALL1_NAME"] == "ok-conn-1", _fail_msg(result)
    assert kv["CALL2_STATUS"] == str(_UNAVAILABLE), _fail_msg(result)
    c1 = int(kv["CALL1_ELAPSED_MS"])
    c2 = int(kv["CALL2_ELAPSED_MS"])
    # Stream 3 failed on GOAWAY receipt, well before stream 1's delayed reply.
    assert c2 + drain_delay_ms // 2 < c1, _fail_msg(result)
    # ...and stream 1 was not cut short by the (5 s) drain timeout either.
    assert c1 < 4000, _fail_msg(result)
    assert kv["CALL3_STATUS"] == str(_OK), _fail_msg(result)
    assert kv["CALL3_NAME"] == "ok-conn-2", _fail_msg(result)
    assert kv["CONNECT_ATTEMPTS"] == "2", _fail_msg(result)

    assert len(conns) == 2, conns
    assert [sid for sid, _ in conns[0]["requests"]] == [1, 3], conns
    assert conns[0]["goaway_sent"] is not None, conns
    # No new stream was opened on the draining connection.
    assert len(conns[1]["requests"]) == 1, conns


def test_goaway_drain_timeout_forces_replace(certs, probe_bin):
    """A stream <= last_stream_id that never completes is failed UNAVAILABLE
    when goaway_drain_timeout (400 ms) expires; the connection is replaced."""
    with H2TestServer(certs.cert, certs.key, mode="goaway_stall_drain") as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "goaway_drain_timeout",
            "--initial-backoff-ms", "150",
            "--goaway-drain-ms", "400",
            "--deadline-ms", "5000",
        )
        conns = srv.wait_for_connections(2, timeout=2.0)
        closed1 = srv.wait_for_conn_closed(1, timeout=2.0)

    kv = _checked(result)
    assert kv["CALL1_STATUS"] == str(_UNAVAILABLE), _fail_msg(result)
    assert kv["CALL1_ORIGIN"] == "local", _fail_msg(result)
    c1 = int(kv["CALL1_ELAPSED_MS"])
    # Drain timer (400 ms) — far below the call's own 10 s deadline.
    assert 380 <= c1 <= 3000, _fail_msg(result)
    assert kv["CALL2_STATUS"] == str(_OK), _fail_msg(result)
    assert kv["CALL2_NAME"] == "ok-conn-2", _fail_msg(result)
    assert kv["CONNECT_ATTEMPTS"] == "2", _fail_msg(result)
    assert len(conns) == 2, conns
    assert closed1 is not None, "client never closed the drained connection"


def test_graceful_goaway_max_connection_age_no_failures(certs, probe_bin):
    """Upstream grpcio server with grpc.max_connection_age_ms=500 (+2 s
    grace) GOAWAYs every connection after ~0.5 s. Fail-fast calls issued
    continuously for 3 s must all succeed: calls arriving during the drain
    queue for the replacement connection instead of failing (gRFC A62)."""
    with RouteGuideTestServer(
        certs.cert, certs.key,
        server_options=[
            ("grpc.max_connection_age_ms", 500),
            ("grpc.max_connection_age_grace_ms", 2000),
        ],
    ) as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "call_loop",
            "--wait-for-ready", "0",
            "--gap-ms", "5",
            "--initial-backoff-ms", "150",
            "--max-backoff-ms", "1000",
            "--goaway-drain-ms", "5000",
            "--wait-ms", "3000",
            "--deadline-ms", "5000",
        )
        peers = srv.peers
    kv = _checked(result)
    msg = "peers: {}{}".format(peers, _fail_msg(result))
    assert int(kv["CALLS"]) >= 20, msg
    assert kv["FAILURES"] == "0", msg
    assert kv["OK_CALLS"] == kv["CALLS"], msg
    # The connection really was replaced (several times), both as seen by
    # the client and by the server.
    assert int(kv["CONNECT_ATTEMPTS"]) >= 2, msg
    assert len(peers) >= 2, msg


def test_multi_address_connect_slice_and_preferred_address(certs, probe_bin):
    """DNS yields [P1, P2]: P1 accepts TCP but never speaks TLS, P2 is the
    real server. P1 gets only its slice of the 4 s attempt
    (max(250 ms, 4 s / 2) = 2 s) before the socket skips to P2, so call 1
    succeeds in < 3 s. After P2 drops that connection, the reconnect tries
    the address that last connected (P2) first: P1 sees no new accept."""
    with _ScriptedFrontend(default="hold") as p1, H2TestServer(
        certs.cert, certs.key, mode="flap_ready_drop", hold_ms=600
    ) as p2:
        result = _run_probe(
            probe_bin, certs, p2.port, "multi_addr_prefers_last",
            "--addr-ports", "{},{}".format(p1.port, p2.port),
            "--connect-timeout-ms", "4000",
            "--initial-backoff-ms", "150",
            "--deadline-ms", "8000",
        )
        p1_accepts = p1.accepted
        conns = p2.wait_for_connections(2, timeout=2.0)
    kv = _checked(result)
    msg = "p1 accepts={} p2 conns={}{}".format(p1_accepts, len(conns), _fail_msg(result))
    assert kv["CALL1_STATUS"] == str(_OK), msg
    assert kv["CALL1_NAME"] == "ok-conn-1", msg
    c1 = int(kv["CALL1_ELAPSED_MS"])
    # P1 was genuinely tried first (its slice elapsed), but not for the whole
    # 4 s attempt.
    assert 1500 <= c1 < 3000, msg
    assert kv["CONNECTION_LOST"] == "1", msg
    # Losing a READY connection is not a failed attempt (gRFC A62).
    assert kv["STATE_BEFORE_CALL2"] == "IDLE", msg
    assert kv["CALL2_STATUS"] == str(_OK), msg
    assert kv["CALL2_NAME"] == "ok-conn-2", msg
    # Straight to P2: no 2 s P1 slice this time.
    assert int(kv["CALL2_ELAPSED_MS"]) < 1000, msg
    assert p1_accepts == 1, msg
    assert len(conns) == 2, msg
    assert kv["CONNECT_ATTEMPTS"] == "2", msg


def _run_multi_addr_once(probe_bin, certs, ports, connect_timeout_ms, deadline_ms):
    return _run_probe(
        probe_bin, certs, ports[-1], "multi_addr_once",
        "--addr-ports", ",".join(str(p) for p in ports),
        "--connect-timeout-ms", str(connect_timeout_ms),
        "--initial-backoff-ms", "150",
        "--deadline-ms", str(deadline_ms),
    )


def test_each_silent_address_gets_its_own_slice(certs, probe_bin):
    """[silent, silent, real] with a 6 s attempt: address 1 gets
    6 s / 3 = 2 s, address 2 the remaining 4 s / 2 = 2 s, so the call
    succeeds after ~4 s -- well before the 6 s attempt deadline. The second
    socket typically reuses the first one's fd number; the switch must still
    re-arm the per-address timer (otherwise address 2 would eat the rest of
    the attempt and address 3 would never be tried)."""
    with _ScriptedFrontend(default="hold") as a1, \
            _ScriptedFrontend(default="hold") as a2, \
            H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as real:
        result = _run_multi_addr_once(
            probe_bin, certs, [a1.port, a2.port, real.port],
            connect_timeout_ms=6000, deadline_ms=10000,
        )
        c1, c2 = a1.connections, a2.connections
        conns = real.wait_for_connections(1, timeout=2.0)
    kv = _checked(result)
    msg = "a1={} a2={} real={}{}".format(c1, c2, conns, _fail_msg(result))
    assert kv["CALL1_STATUS"] == str(_OK), msg
    assert kv["CONNECT_ATTEMPTS"] == "1", msg
    elapsed = int(kv["CALL1_ELAPSED_MS"])
    assert 3500 <= elapsed < 5500, msg
    assert len(c1) == 1 and len(c2) == 1 and len(conns) == 1, msg
    slice1 = (c2[0]["accepted"] - c1[0]["accepted"]) * 1000.0
    slice2 = (conns[0]["accepted"] - c2[0]["accepted"]) * 1000.0
    assert 1800 <= slice1 <= 2400, msg
    assert 1800 <= slice2 <= 2400, msg


def test_refused_address_then_silent_address_then_real(certs, probe_bin):
    """[closed port, silent, real]: the refusal moves on at once, and the
    silent address then gets its own fresh slice of what is left
    (~6 s / 2 = 3 s), after which the real server connects."""
    closed = _reserve_port()
    with _ScriptedFrontend(default="hold") as silent, \
            H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as real:
        result = _run_multi_addr_once(
            probe_bin, certs, [closed, silent.port, real.port],
            connect_timeout_ms=6000, deadline_ms=10000,
        )
        cs = silent.connections
        conns = real.wait_for_connections(1, timeout=2.0)
    kv = _checked(result)
    msg = "silent={} real={}{}".format(cs, conns, _fail_msg(result))
    assert kv["CALL1_STATUS"] == str(_OK), msg
    elapsed = int(kv["CALL1_ELAPSED_MS"])
    assert 2600 <= elapsed < 4500, msg
    assert len(cs) == 1 and len(conns) == 1, msg
    silent_slice = (conns[0]["accepted"] - cs[0]["accepted"]) * 1000.0
    assert 2700 <= silent_slice <= 3500, msg


def test_refused_address_then_slow_real_server_does_not_time_out(certs, probe_bin):
    """[closed port, real-but-slow (1.3 s before its TLS bytes flow)] with a
    2 s attempt. Address 1's slice (2 s / 2 = 1 s) must not survive the
    instant refusal and expire on address 2 (fd number reused): with no
    address left after it, address 2 is bounded only by the attempt."""
    closed = _reserve_port()
    with H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as backend, \
            _ScriptedFrontend(default="proxy", backend_port=backend.port,
                              hold_ms=10000, delay_ms=1300) as slow:
        result = _run_multi_addr_once(
            probe_bin, certs, [closed, slow.port],
            connect_timeout_ms=2000, deadline_ms=5000,
        )
        accepted = slow.accepted
    kv = _checked(result)
    msg = "slow accepts={}{}".format(accepted, _fail_msg(result))
    assert kv["CALL1_STATUS"] == str(_OK), msg
    assert "connect to address timed out" not in kv["CALL1_MESSAGE"], msg
    assert kv["CONNECT_ATTEMPTS"] == "1", msg
    assert accepted == 1, msg
    assert 1200 <= int(kv["CALL1_ELAPSED_MS"]) < 2000, msg


def test_refused_address_then_real_server_connects_at_once(certs, probe_bin):
    """[closed port, real]: the refusal is not a timeout and costs nothing."""
    closed = _reserve_port()
    with H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as real:
        result = _run_multi_addr_once(
            probe_bin, certs, [closed, real.port],
            connect_timeout_ms=6000, deadline_ms=10000,
        )
    kv = _checked(result)
    assert kv["CALL1_STATUS"] == str(_OK), _fail_msg(result)
    assert "connect to address timed out" not in kv["CALL1_MESSAGE"], _fail_msg(result)
    assert int(kv["CALL1_ELAPSED_MS"]) < 1000, _fail_msg(result)
    assert kv["CONNECT_ATTEMPTS"] == "1", _fail_msg(result)


@pytest.mark.parametrize("wait_for_ready", ["1", "0"])
def test_ready_then_goaway_without_streams_is_paced_by_backoff(
    certs, probe_bin, wait_for_ready
):
    """Every connection reaches READY (server SETTINGS) and is immediately
    GOAWAY(last_stream_id=0)'d before any stream is opened. Such a
    connection did no work, so losing it consumes backoff (200, 400,
    800 ms ... measured from attempt start) instead of reconnecting at once;
    the channel stays IDLE meanwhile and the queued call -- wait-for-ready
    or fail-fast alike -- waits, ending DEADLINE_EXCEEDED after 3 s instead
    of driving a reconnect storm. (Connections that carried a stream still
    reconnect at once: see the max_connection_age test, zero failures.)"""
    with H2TestServer(certs.cert, certs.key, mode="settings_then_goaway") as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "call_loop",
            "--host", "127.0.0.1",
            "--wait-for-ready", wait_for_ready,
            "--wait-ms", "1",  # exactly one call
            "--initial-backoff-ms", "200",
            "--max-backoff-ms", "10000",
            "--multiplier", "2",
            "--jitter", "0",
            "--deadline-ms", "3000",
        )
        conns = srv.connections
    kv = _checked(result)
    accepted = [c["accepted"] for c in conns]
    msg = "accept gaps (ms): {}{}".format(_gaps_ms(accepted), _fail_msg(result))
    assert kv["CALLS"] == "1", msg
    assert kv["FIRST_FAILURE_STATUS"] == str(_DEADLINE_EXCEEDED), msg
    assert all(c["goaway_sent"] is not None for c in conns), msg
    # Attempts at ~0, 200, 600, 1400 (next at 3000): bounded, no storm.
    attempts = int(kv["CONNECT_ATTEMPTS"])
    assert 3 <= attempts <= 6, msg
    assert 3 <= len(conns) <= 6, msg
    g = _gaps_ms(accepted[:4])
    assert g[0] >= 170, msg
    assert g[1] >= 340, msg
    if len(g) >= 3:
        assert g[2] >= 680, msg
    assert g[1] > g[0] + 100, msg


# --- Failure origin -------------------------------------------------------------


def test_cancel_failure_origin_local_vs_server(certs, probe_bin):
    """CANCELLED from a local TryCancel is tagged local; CANCELLED from the
    server (grpc-status trailers or RST_STREAM(CANCEL)) is tagged server —
    both on the core channel and through the public shim."""
    with H2TestServer(certs.cert, certs.key, mode="server_cancel") as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "cancel_origin_check",
            "--deadline-ms", "5000",
            "--cancel-after-ms", "150",
        )
        resets = srv.wait_for_resets(1, timeout=2.0)

    kv = _checked(result)
    assert kv["LOCAL_STATUS"] == str(_CANCELLED), _fail_msg(result)
    assert kv["LOCAL_ORIGIN"] == "local", _fail_msg(result)
    assert kv["SERVER_STATUS"] == str(_CANCELLED), _fail_msg(result)
    assert kv["SERVER_ORIGIN"] == "server", _fail_msg(result)
    assert kv["SERVER_MESSAGE"] == "server-cancelled", _fail_msg(result)
    assert kv["SERVER_RST_STATUS"] == str(_CANCELLED), _fail_msg(result)
    assert kv["SERVER_RST_ORIGIN"] == "server", _fail_msg(result)

    assert kv["SHIM_SERVER_STATUS"] == str(_CANCELLED), _fail_msg(result)
    assert kv["SHIM_SERVER_LOCAL"] == "0", _fail_msg(result)
    assert kv["SHIM_LOCAL_READ_OK"] == "0", _fail_msg(result)
    assert kv["SHIM_LOCAL_STATUS"] == str(_CANCELLED), _fail_msg(result)
    assert kv["SHIM_LOCAL_LOCAL"] == "1", _fail_msg(result)

    # The local cancel reached the wire as RST_STREAM(CANCEL) on stream 1.
    assert (1, _H2_CANCEL) in resets, resets


# --- Multi-address TLS fallback (§4.1, Fix #5) ----------------------------------


class _PlainTcpRejecter:
    """Plain-TCP listener on 127.0.0.1 that answers every connection with an
    HTTP/1.1 400 and closes: the TCP connect succeeds, the TLS handshake is
    guaranteed to fail. Counts accepted connections."""

    def __init__(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(8)
        self._sock.settimeout(0.1)
        self.port = self._sock.getsockname()[1]
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._accepted = 0
        self._thread = threading.Thread(target=self._loop, daemon=True)

    @property
    def accepted(self):
        with self._lock:
            return self._accepted

    def _loop(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self._lock:
                self._accepted += 1
            try:
                conn.sendall(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
            except OSError:
                pass
            finally:
                conn.close()

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join(timeout=5.0)
        self._sock.close()


def _run_tls_fallback(probe_bin, certs, ports):
    return _checked(
        _run_probe(
            probe_bin, certs, ports[-1], "tls_addr_fallback",
            "--addr-ports", ",".join(str(p) for p in ports),
            "--deadline-ms", "10000",
        )
    )


def test_tls_fallback_past_plain_tcp_listener(certs, probe_bin):
    """Address 1 accepts TCP but speaks HTTP/1.1 (TLS handshake fails):
    TlsSocket must fall back to address 2 (h2 TLS server) and connect."""
    with _PlainTcpRejecter() as bad, H2TestServer(
        certs.cert, certs.key, mode="multi_conn_ok"
    ) as good:
        kv = _run_tls_fallback(probe_bin, certs, [bad.port, good.port])
        bad_accepted = bad.accepted
        conns = good.wait_for_connections(1, timeout=2.0)

    assert kv["CONNECTED"] == "1", kv
    assert kv["TLS_STATE"] == "CONNECTED", kv
    assert kv["ALPN"] == "h2", kv
    assert kv["PEER_PORT"] == str(good.port), kv
    # Address 1 was genuinely tried first (not skipped).
    assert bad_accepted == 1, bad_accepted
    assert len(conns) == 1, conns


def test_tls_fallback_past_http11_alpn_server(certs, probe_bin):
    """Address 1 completes a TLS handshake but negotiates no h2 (http/1.1-only
    ALPN): an ALPN failure must also fall back to address 2."""
    with TlsTestServer(certs.cert, certs.key, alpn_protocols=["http/1.1"]) as bad, \
            H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as good:
        kv = _run_tls_fallback(probe_bin, certs, [bad.port, good.port])
        conns = good.wait_for_connections(1, timeout=2.0)

    assert kv["CONNECTED"] == "1", kv
    assert kv["ALPN"] == "h2", kv
    assert kv["PEER_PORT"] == str(good.port), kv
    assert len(conns) == 1, conns


def test_tls_fallback_all_fail_reports_tls_error(certs, probe_bin):
    """Every address fails: an earlier address's ALPN failure is reported in
    preference to the last address's plain TCP connect() refusal."""
    refused = _reserve_port()
    with TlsTestServer(certs.cert, certs.key, alpn_protocols=["http/1.1"]) as bad:
        kv = _run_tls_fallback(probe_bin, certs, [bad.port, refused])

    assert kv["CONNECTED"] == "0", kv
    assert kv["TLS_STATE"] == "FAILED", kv
    assert kv["ALPN"] == "-", kv
    assert "did not negotiate HTTP/2 via ALPN" in kv["ERROR"], kv
    assert "connect() failed" not in kv["ERROR"], kv
