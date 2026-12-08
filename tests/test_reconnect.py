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
import ssl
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
_UNAUTHENTICATED = 16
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
    assert int(kv["CALLFF_ELAPSED_MS"]) < 800, _fail_msg(result)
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
      - "tls_hold": complete a TLS handshake (``tls_certs``, ALPN h2), then
        read and discard until the client closes or stop() -- a peer that
        never sends HTTP/2 SETTINGS.
    ``set_default()`` changes the action for later connections.
    Records per-connection {"action", "accepted", "tls_done", "closed"}
    (monotonic s).
    """

    def __init__(self, script=(), default="reject", backend_port=None, hold_ms=0,
                 delay_ms=0, tls_certs=None):
        self._script = list(script)
        self._default = default
        self._tls_ctx = None
        if tls_certs is not None:
            self._tls_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            self._tls_ctx.load_cert_chain(certfile=tls_certs.cert, keyfile=tls_certs.key)
            self._tls_ctx.set_alpn_protocols(["h2"])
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
        self._cond = threading.Condition(self._lock)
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

    def wait_for_accepted(self, count, timeout=5.0):
        deadline = time.monotonic() + timeout
        with self._cond:
            while len(self._conns) < count:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return len(self._conns)
                self._cond.wait(rem)
            return len(self._conns)

    def set_default(self, action):
        with self._lock:
            self._default = action

    def _loop(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self._cond:
                idx = len(self._conns)
                action = self._script[idx] if idx < len(self._script) else self._default
                rec = {"action": action, "accepted": time.monotonic(), "tls_done": None,
                       "closed": None}
                self._conns.append(rec)
                self._cond.notify_all()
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
        elif action == "tls_hold":
            try:
                conn.settimeout(5.0)
                tls = self._tls_ctx.wrap_socket(conn, server_side=True)
            except (ssl.SSLError, OSError):
                self._close(rec, conn)
                return
            with self._lock:
                rec["tls_done"] = time.monotonic()
            tls.settimeout(0.05)
            while not self._stop.is_set():
                try:
                    if not tls.recv(65536):
                        break
                except socket.timeout:
                    continue
                except (ssl.SSLError, OSError):
                    break
            self._close(rec, tls)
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


def _attempt_starts_ms(kv):
    """Client-side connect attempt start times (ms, probe clock) from the
    probe's ATTEMPT_STARTS_MS. Backoff pacing is asserted on these rather
    than on server accept timestamps, whose connect + server-thread
    scheduling skew (Python GIL, sanitizer slowdown) varies per attempt."""
    raw = kv.get("ATTEMPT_STARTS_MS", "-")
    return [] if raw == "-" else [float(x) for x in raw.split(",")]


def _gaps(starts_ms):
    return [b - a for a, b in zip(starts_ms, starts_ms[1:])]


def test_no_reconnect_storm_when_ready_connections_flap(certs, probe_bin):
    """A server that completes the handshake + SETTINGS and then closes each
    connection (~250 ms READY) must not drive reconnects on its own: losing
    a READY connection that carried a call leaves the channel IDLE until a
    call needs it (gRFC A62), so connections never outnumber the calls
    issued. (The hold leaves time for the call to go out even on a loaded
    sanitizer run: a connection lost before carrying any stream, within the
    anti-flap window, would count as a failed attempt and be retried.)"""
    # One call, then 2.5 s idle: exactly one connection.
    with H2TestServer(
        certs.cert, certs.key, mode="flap_ready_drop", hold_ms=250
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
        certs.cert, certs.key, mode="flap_ready_drop", hold_ms=250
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
    # Client attempt i is server connection i: every attempt reaches the
    # frontend's accept().
    starts = _attempt_starts_ms(kv)
    msg = "attempt gaps (ms): {} proxy READY->reconnect: {:.0f} ms{}".format(
        _gaps(starts[:7]),
        (conns[4]["accepted"] - conns[3]["closed"]) * 1000.0,
        _fail_msg(result),
    )
    assert len(starts) >= 6, msg
    return kv, conns, starts, msg


def _assert_failed_attempt_growth(starts, msg):
    # Consecutive failed attempts: 150, 240, 384 ms (1.6x, jitter 0), measured
    # attempt start to attempt start. Timers never fire early; the
    # client-side start estimates are within a few ms of the true start,
    # and the 10 % slack on the lower bounds absorbs that.
    g = _gaps(starts[:4])
    assert g[0] >= 135, msg
    assert g[1] >= 216, msg
    assert g[2] >= 345, msg
    _assert_gaps_grow(g, 100, msg)


def _assert_gaps_grow(g, min_growth_ms, msg):
    """Growth, not a constant delay: the third gap exceeds the *faster* of
    the first two by ``min_growth_ms``. An attempt that outlasts its backoff
    (the next one then starts when it fails) stretches a gap; on a loaded
    sanitizer run that happens to a single attempt now and then (the cold
    first TLS handshake, or a server thread starved of the GIL), so the
    check tolerates one stretched gap among the first two. The lower bounds
    (timers never fire early) are asserted separately."""
    assert g[2] > min(g[0], g[1]) + min_growth_ms, msg


def test_backoff_anti_flap_growth_vs_ready_stability_reset(certs, probe_bin):
    # Part A — anti-flap: the READY connection (which carries the queued
    # calls) lasts ~1 s, far below the 5 s ready_stability_threshold. Losing
    # it reconnects at once (no backoff consumed: the next backoff would be
    # 614 ms), and the failed attempts that follow continue the growth
    # (attempt 5 -> 614 ms) instead of restarting from 150 ms.
    kv, conns, starts, msg = _run_flap_scenario(
        certs, probe_bin, hold_ms=1000, ready_stability_ms=5000
    )
    _assert_failed_attempt_growth(starts, msg)
    assert (conns[4]["accepted"] - conns[3]["closed"]) * 1000.0 < 550, msg
    gap_after_flap = starts[5] - starts[4]
    assert gap_after_flap >= 520, msg
    assert int(kv["OK_CALLS"]) >= 1, msg

    # Part B — stability reset: the READY connection holds ~1 s, well above
    # the 250 ms threshold, so the backoff restarts from initial (150 ms; it
    # would be 614 ms without the reset).
    kv, conns, starts, msg = _run_flap_scenario(
        certs, probe_bin, hold_ms=1000, ready_stability_ms=250
    )
    _assert_failed_attempt_growth(starts, msg)
    assert (conns[4]["accepted"] - conns[3]["closed"]) * 1000.0 < 550, msg
    gap_after_stable = starts[5] - starts[4]
    assert 127 <= gap_after_stable < 480, msg
    if len(starts) >= 7:
        # ... and grows again from there (240 ms).
        assert starts[6] - starts[5] >= 204, msg
    assert int(kv["OK_CALLS"]) >= 1, msg


def test_reconnect_delay_measured_from_attempt_start(certs, probe_bin):
    """Each failed attempt takes ~400 ms (the peer accepts, stays silent,
    then closes). With a constant 800 ms backoff the next attempt starts
    800 ms after the previous one *started* (connection-backoff.md), not
    800 ms after it failed (which would be ~1200 ms)."""
    with _ScriptedFrontend(default="hold_then_close", hold_ms=400) as front:
        result = _run_probe(
            probe_bin, certs, front.port, "backoff_observe",
            "--host", "127.0.0.1",
            "--initial-backoff-ms", "800",
            "--max-backoff-ms", "800",
            "--multiplier", "1.0",
            "--jitter", "0",
            "--connect-timeout-ms", "2000",
            "--wait-ms", "2900",
            "--deadline-ms", "2000",
        )
        conns = front.connections
    kv = _checked(result)
    starts = _attempt_starts_ms(kv)
    msg = "attempt gaps (ms): {} accept gaps (ms): {}{}".format(
        _gaps(starts), _gaps_ms([c["accepted"] for c in conns]), _fail_msg(result))
    assert kv["CALL1_STATUS"] == str(_UNAVAILABLE), msg
    assert len(starts) >= 3, msg
    for g in _gaps(starts[:4]):
        assert 680 <= g < 1100, msg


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
    assert 3200 <= elapsed < 7500, msg
    assert len(c1) == 1 and len(c2) == 1 and len(conns) == 1, msg
    slice1 = (c2[0]["accepted"] - c1[0]["accepted"]) * 1000.0
    slice2 = (conns[0]["accepted"] - c2[0]["accepted"]) * 1000.0
    assert 1600 <= slice1 <= 3200, msg
    assert 1600 <= slice2 <= 3200, msg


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
    assert 2400 <= elapsed < 5200, msg
    assert len(cs) == 1 and len(conns) == 1, msg
    silent_slice = (conns[0]["accepted"] - cs[0]["accepted"]) * 1000.0
    assert 2500 <= silent_slice <= 4200, msg


def test_refused_address_then_slow_real_server_does_not_time_out(certs, probe_bin):
    """[closed port, real-but-slow (1.8 s before its TLS bytes flow)] with a
    3 s attempt. Address 1's slice (3 s / 2 = 1.5 s) must not survive the
    instant refusal and expire on address 2 (fd number reused): with no
    address left after it, address 2 is bounded only by the attempt."""
    closed = _reserve_port()
    with H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as backend, \
            _ScriptedFrontend(default="proxy", backend_port=backend.port,
                              hold_ms=10000, delay_ms=1800) as slow:
        result = _run_multi_addr_once(
            probe_bin, certs, [closed, slow.port],
            connect_timeout_ms=3000, deadline_ms=6000,
        )
        accepted = slow.accepted
    kv = _checked(result)
    msg = "slow accepts={}{}".format(accepted, _fail_msg(result))
    assert kv["CALL1_STATUS"] == str(_OK), msg
    assert "connect to address timed out" not in kv["CALL1_MESSAGE"], msg
    assert kv["CONNECT_ATTEMPTS"] == "1", msg
    assert accepted == 1, msg
    assert 1600 <= int(kv["CALL1_ELAPSED_MS"]) < 3500, msg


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


def _run_settings_then_goaway(certs, probe_bin, wait_for_ready, wait_ms, gap_ms):
    with H2TestServer(certs.cert, certs.key, mode="settings_then_goaway") as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "call_loop",
            "--host", "127.0.0.1",
            "--wait-for-ready", wait_for_ready,
            "--wait-ms", str(wait_ms),
            "--gap-ms", str(gap_ms),
            "--initial-backoff-ms", "200",
            "--max-backoff-ms", "10000",
            "--multiplier", "2",
            "--jitter", "0",
            "--deadline-ms", "3000",
        )
        conns = srv.connections
    kv = _checked(result)
    starts = _attempt_starts_ms(kv)
    msg = "attempt gaps (ms): {}{}".format(_gaps(starts), _fail_msg(result))
    assert len(conns) >= 3, msg
    # Every connection got the server's GOAWAY, except possibly the last:
    # the attempt due at ~3000 ms races the probe's own 3 s deadline and
    # shutdown, which may close it before the server's SETTINGS + GOAWAY.
    assert all(c["goaway_sent"] is not None for c in conns[:-1]), msg
    # Attempts at ~0, 200, 600, 1400 (next at 3000): bounded, no storm.
    attempts = int(kv["CONNECT_ATTEMPTS"])
    assert 3 <= attempts <= 6, msg
    assert 3 <= len(conns) <= 6, msg
    assert len(starts) >= 4, msg
    g = _gaps(starts[:4])
    assert g[0] >= 170, msg
    assert g[1] >= 340, msg
    assert g[2] >= 680, msg
    # Doubling, not a constant delay (expected 800 vs 200 / 400 ms).
    _assert_gaps_grow(g, 200, msg)
    # Each lost connection was a failed attempt: still in (sticky)
    # TRANSIENT_FAILURE between the paced attempts.
    assert kv["STATE_AT_END"] == "TRANSIENT_FAILURE", msg
    return kv, msg


def test_ready_then_goaway_without_streams_is_paced_by_backoff_wait_for_ready(
    certs, probe_bin
):
    """Every connection reaches READY (server SETTINGS) and is immediately
    GOAWAY(last_stream_id=0)'d before any stream is opened. Such a
    connection did no work, so losing it counts as a failed attempt:
    TRANSIENT_FAILURE + backoff (200, 400, 800 ms ... measured from attempt
    start) instead of an immediate reconnect. The queued wait-for-ready call
    waits through it, ending DEADLINE_EXCEEDED after 3 s, without driving a
    reconnect storm. (Connections that carried a stream still reconnect at
    once: see the max_connection_age test, zero failures.)"""
    kv, msg = _run_settings_then_goaway(certs, probe_bin, "1", wait_ms=1, gap_ms=0)
    assert kv["CALLS"] == "1", msg
    assert kv["FIRST_FAILURE_STATUS"] == str(_DEADLINE_EXCEEDED), msg


def test_ready_then_goaway_without_streams_fails_fail_fast_calls_fast(certs, probe_bin):
    """Same server, fail-fast calls back to back for 2.5 s: each lost
    connection is a failed attempt (TRANSIENT_FAILURE), so fail-fast calls
    fail UNAVAILABLE at once instead of queueing for the next paced attempt
    -- and their volume never speeds up the backoff-paced reconnects."""
    kv, msg = _run_settings_then_goaway(certs, probe_bin, "0", wait_ms=2500, gap_ms=20)
    calls = int(kv["CALLS"])
    assert calls >= 20, msg
    assert kv["OK_CALLS"] == "0", msg
    assert kv["FAILURES"] == str(calls), msg
    assert kv["FIRST_FAILURE_STATUS"] == str(_UNAVAILABLE), msg
    assert "GOAWAY" in kv["FIRST_FAILURE_MESSAGE"], msg
    assert int(kv["FIRST_FAILURE_MS"]) < 1000, msg
    # No call waited for a paced attempt (the gaps grow to 800 ms; a call
    # queued for one would wait hundreds of ms).
    assert int(kv["MAX_CALL_MS"]) < 650, msg


@pytest.mark.parametrize("initial_backoff_ms", ["1000", "5000"])
def test_ready_connection_lost_after_flap_window_goes_idle(
    certs, probe_bin, initial_backoff_ms
):
    """Regression: a healthy server that closes each connection 1.5 s after
    its SETTINGS (e.g. an idle-connection timeout). The anti-flap window is
    min(ready_stability_threshold, 1 s) = 1 s whatever the initial backoff
    (also with a 5 s one), so losing the unused READY connection after
    1.5 s is not a failed attempt: the channel goes IDLE and stays there (no
    backoff-paced reconnects, no TRANSIENT_FAILURE) until calls need it, and
    fail-fast calls then all succeed."""
    with H2TestServer(
        certs.cert, certs.key, mode="flap_ready_drop", hold_ms=1500
    ) as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "ready_drop_idle",
            "--host", "127.0.0.1",
            "--initial-backoff-ms", initial_backoff_ms,
            "--max-backoff-ms", "120000",
            "--multiplier", "1.6",
            "--jitter", "0",
            "--wait-ms", "6000",
            "--calls", "4",
            "--gap-ms", "1600",
            "--deadline-ms", "5000",
        )
        conns = srv.connections
    kv = _checked(result)
    msg = "conns={}{}".format(len(conns), _fail_msg(result))
    assert kv["READY"] == "1", msg
    assert kv["CONNECTION_LOST"] == "1", msg
    assert int(kv["LOST_AFTER_MS"]) >= 1200, msg
    assert kv["STATE_AFTER_LOSS"] == "IDLE", msg
    assert kv["STATE_AFTER_IDLE_WAIT"] == "IDLE", msg
    assert kv["CONNECT_ATTEMPTS_WHILE_IDLE"] == "1", msg
    assert kv["OK_CALLS"] == "4", msg
    assert kv["CALL_STATUSES"] == ",".join([str(_OK)] * 4), msg
    assert "TRANSIENT_FAILURE" not in kv["STATES"].split(","), msg
    assert kv["CONNECT_ATTEMPTS"] == "5", msg
    assert len(conns) == 5, msg


# --- Sticky TRANSIENT_FAILURE / ResetConnectionBackoff / idle / preferred ------


def _communicate(proc, acc):
    try:
        out, err = proc.communicate(timeout=_PROBE_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        proc.kill()
        out, err = proc.communicate()
    return subprocess.CompletedProcess(proc.args, proc.returncode, acc + out, err)


def _popen_probe(probe_bin, certs, port, mode, *extra_args):
    return subprocess.Popen(
        _probe_cmd(probe_bin, certs, port, mode, *extra_args),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def test_sticky_transient_failure_fails_fast_during_retries(certs, probe_bin):
    """gRFC A62 sticky TRANSIENT_FAILURE. The peer accepts TCP but never
    speaks TLS, so every attempt fails at the 1.5 s connect timeout. The
    first fail-fast call waits for attempt 1 and fails UNAVAILABLE after
    ~1.5 s. Attempt 2 then runs (internally CONNECTING) but the channel
    keeps reporting TRANSIENT_FAILURE, so a fail-fast call issued during it
    fails in well under the connect timeout, while a wait-for-ready call
    queues. Once the peer becomes a real server, the queued call succeeds and
    the channel goes READY -- with no CONNECTING/IDLE reported in between."""
    with H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as backend, \
            _ScriptedFrontend(default="hold", backend_port=backend.port,
                              hold_ms=60000) as front:
        proc = _popen_probe(
            probe_bin, certs, front.port, "sticky_tf",
            "--host", "127.0.0.1",
            "--connect-timeout-ms", "1500",
            "--initial-backoff-ms", "300",
            "--max-backoff-ms", "300",
            "--jitter", "0",
            "--deadline-ms", "5000",
        )
        out = _read_lines_until(proc, lambda ln: ln.startswith("SWITCH=1"), 15.0)
        # Attempt 2's TCP connect completed via the listen backlog; wait for
        # the frontend to accept it (as "hold") before switching to "proxy".
        accepted_at_switch = front.wait_for_accepted(2, timeout=3.0)
        front.set_default("proxy")
        proc.stdin.write("go\n")
        proc.stdin.flush()
        result = _communicate(proc, out)
        conns = front.connections
    kv = _checked(result)
    msg = "conns={}{}".format(conns, _fail_msg(result))

    assert kv["CALL1_STATUS"] == str(_UNAVAILABLE), msg
    assert 1300 <= int(kv["CALL1_ELAPSED_MS"]) < 3000, msg
    assert kv["STATE_AFTER_CALL1"] == "TRANSIENT_FAILURE", msg
    assert kv["ATTEMPT2_STARTED"] == "1", msg
    assert kv["STATE_DURING_ATTEMPT2"] == "TRANSIENT_FAILURE", msg
    assert accepted_at_switch >= 2, msg

    assert kv["FF_STATUS"] == str(_UNAVAILABLE), msg
    assert kv["FF_ORIGIN"] == "local", msg
    assert int(kv["FF_ELAPSED_MS"]) < 600, msg
    assert kv["FF_MESSAGE"] != "-", msg
    assert kv["STATE_AFTER_FF"] == "TRANSIENT_FAILURE", msg
    assert kv["WFR_DONE_BEFORE_SWITCH"] == "0", msg

    assert kv["WFR_STATUS"] == str(_OK), msg
    assert kv["WFR_NAME"] == "ok-conn-1", msg
    assert kv["STATE_AT_END"] == "READY", msg
    # Every published state, in order: TRANSIENT_FAILURE throughout the
    # retries until READY.
    assert kv["STATES"] == "IDLE,CONNECTING,TRANSIENT_FAILURE,READY", msg
    assert int(kv["CONNECT_ATTEMPTS"]) >= 3, msg


def test_reset_connection_backoff_reconnects_at_once(certs, probe_bin):
    """Call 1 fails against a closed port: TRANSIENT_FAILURE with a 10 s
    reconnect backoff. The server then starts; the channel stays in
    TRANSIENT_FAILURE (no attempt) until ResetConnectionBackoff(), which
    connects immediately. On a READY channel the reset changes nothing."""
    port = _reserve_port()
    proc = _popen_probe(
        probe_bin, certs, port, "reset_backoff",
        "--host", "127.0.0.1",
        "--initial-backoff-ms", "10000",
        "--max-backoff-ms", "10000",
        "--jitter", "0",
        "--wait-ms", "300",
        "--deadline-ms", "3000",
    )
    try:
        out = _read_lines_until(proc, lambda ln: ln.startswith("READY_FOR_SERVER=1"), 10.0)
        with H2TestServer(certs.cert, certs.key, mode="multi_conn_ok", port=port) as srv:
            proc.stdin.write("go\n")
            proc.stdin.flush()
            result = _communicate(proc, out)
            conns = srv.connections
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()
    kv = _checked(result)
    msg = "conns={}{}".format(len(conns), _fail_msg(result))
    assert kv["CALL1_STATUS"] == str(_UNAVAILABLE), msg
    assert kv["STATE_AFTER_CALL1"] == "TRANSIENT_FAILURE", msg
    assert kv["STATE_BEFORE_RESET"] == "TRANSIENT_FAILURE", msg
    assert kv["CONNECT_ATTEMPTS_BEFORE_RESET"] == "1", msg
    assert kv["RESET_READY"] == "1", msg
    assert int(kv["RESET_TO_READY_MS"]) < 2000, msg
    assert kv["CONNECT_ATTEMPTS_AFTER_RESET"] == "2", msg
    assert kv["CALL2_STATUS"] == str(_OK), msg
    assert kv["CALL2_NAME"] == "ok-conn-1", msg
    assert kv["STATE_AFTER_READY_RESET"] == "READY", msg
    assert kv["CONNECT_ATTEMPTS"] == "2", msg
    assert len(conns) == 1, msg


@pytest.mark.parametrize("stability_ms,want_state,want_status", [
    ("300", "IDLE", _OK),
    # Control: the same loss before the threshold is a failed attempt.
    ("5000", "TRANSIENT_FAILURE", _UNAVAILABLE),
])
def test_reset_backoff_while_ready_keeps_ready_stability(
    certs, probe_bin, stability_ms, want_state, want_status
):
    """ResetConnectionBackoff() while READY must keep the READY timestamp.
    Connect without a call, reset the backoff, and ~800 ms later the server
    GOAWAYs the connection, which never carried a stream. The anti-flap
    window is min(ready_stability_threshold, 1 s): 300 ms here, so the loss
    is of a stable connection: IDLE, and a fail-fast call reconnects and
    succeeds (were the timestamp forgotten, it would count as a failed
    attempt: TRANSIENT_FAILURE and UNAVAILABLE). Control: with a 5 s
    threshold the window is 1 s and the same loss (~800 ms) is a failed
    attempt."""
    with H2TestServer(certs.cert, certs.key, mode="goaway_idle_then_ok", hold_ms=800) as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "reset_while_ready",
            "--host", "127.0.0.1",
            "--ready-stability-ms", stability_ms,
            "--initial-backoff-ms", "3000",
            "--max-backoff-ms", "3000",
            "--jitter", "0",
            "--deadline-ms", "2000",
        )
        conns = srv.connections
    kv = _checked(result)
    msg = "conns={}{}".format(conns, _fail_msg(result))
    assert kv["READY"] == "1", msg
    assert kv["STATE_AFTER_RESET"] == "READY", msg
    assert kv["CONNECTION_LOST"] == "1", msg
    assert int(kv["LOST_AFTER_MS"]) >= 500, msg
    assert conns[0]["goaway_sent"] is not None, msg
    assert conns[0]["requests"] == [], msg
    assert kv["STATE_AFTER_LOSS"] == want_state, msg
    assert kv["CALL1_STATUS"] == str(want_status), msg
    if want_status == _OK:
        assert kv["CALL1_NAME"] == "ok-conn-2", msg
        assert kv["CONNECT_ATTEMPTS"] == "2", msg
    else:
        assert int(kv["CALL1_ELAPSED_MS"]) < 600, msg


def test_client_idle_timeout_closes_with_goaway_and_goes_idle(certs, probe_bin):
    """client_idle_timeout = 600 ms. Calls ~100 ms apart keep one connection
    busy for 1.5 s. Once idle for 600 ms the client sends GOAWAY, closes, and
    the channel is IDLE with no reconnect. RequestConnect() (GetState(true))
    connects again from IDLE; that unused connection idles out too, and the
    next call reconnects and succeeds."""
    with H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "idle_timeout",
            "--host", "127.0.0.1",
            "--idle-timeout-ms", "600",
            "--wait-ms", "1500",
            "--gap-ms", "100",
            "--post-wait-ms", "700",
            "--deadline-ms", "3000",
        )
        conns = srv.wait_for_connections(3, timeout=2.0)
        srv.wait_for_goaways(2, timeout=2.0)
        conns = srv.connections
    kv = _checked(result)
    msg = "conns={}{}".format(conns, _fail_msg(result))

    busy = int(kv["BUSY_CALLS"])
    assert busy >= 8, msg
    assert kv["BUSY_FAILURES"] == "0", msg
    # Activity kept the first connection open past the idle timeout.
    assert kv["BUSY_NAMES"].split(",") == ["ok-conn-1"] * busy, msg
    assert kv["CONNECT_ATTEMPTS_AFTER_BUSY"] == "1", msg

    assert kv["WENT_IDLE"] == "1", msg
    assert 450 <= int(kv["IDLE_AFTER_MS"]) < 2500, msg
    assert kv["STATE_AFTER_IDLE_WAIT"] == "IDLE", msg
    assert kv["CONNECT_ATTEMPTS_WHILE_IDLE"] == "1", msg

    assert kv["REQUEST_CONNECT_READY"] == "1", msg
    assert kv["CONNECT_ATTEMPTS_AFTER_REQUEST"] == "2", msg
    assert kv["IDLE_AGAIN"] == "1", msg
    assert 450 <= int(kv["IDLE_AGAIN_AFTER_MS"]) < 2500, msg

    assert kv["CALL2_STATUS"] == str(_OK), msg
    assert kv["CALL2_NAME"] == "ok-conn-3", msg
    assert kv["CONNECT_ATTEMPTS"] == "3", msg

    assert len(conns) == 3, msg
    # The idle closes were graceful: the server got the client's GOAWAY.
    assert len(conns[0]["goaways"]) >= 1, msg
    assert len(conns[0]["requests"]) == busy, msg
    assert len(conns[1]["goaways"]) >= 1, msg
    assert conns[1]["requests"] == [], msg
    assert len(conns[2]["requests"]) == 1, msg


@pytest.mark.parametrize("mode,want_status", [
    ("idle_after_cancel", _CANCELLED),
    ("idle_after_deadline", _DEADLINE_EXCEEDED),
])
def test_client_idle_clock_restarts_when_call_removed_locally(
    certs, probe_bin, mode, want_status
):
    """client_idle_timeout = 800 ms. The connection comes up without a call;
    a call the server never answers starts at once and is removed locally
    ~350 ms after READY (TryCancel, or its own 350 ms deadline). The idle
    clock restarts at that removal: the connection stays up for a full idle
    timeout (800 ms) after it, not just the ~450 ms left of the timeout
    counted from READY / the call's start."""
    with H2TestServer(certs.cert, certs.key, mode="stall_after_headers") as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, mode,
            "--host", "127.0.0.1",
            "--idle-timeout-ms", "800",
            "--cancel-after-ms", "350",
            "--deadline-ms", "3000",
        )
        srv.wait_for_goaways(1, timeout=2.0)
        conns = srv.connections
    kv = _checked(result)
    msg = "conns={}{}".format(conns, _fail_msg(result))
    assert kv["READY"] == "1", msg
    assert kv["CALL_STATUS"] == str(want_status), msg
    assert kv["CALL_ORIGIN"] == "local", msg
    # The removal came well before the idle timeout counted from READY / the
    # call's start would have expired (800 ms).
    assert 250 <= int(kv["REMOVED_AFTER_READY_MS"]) < 700, msg
    assert kv["STATE_AT_REMOVAL"] == "READY", msg
    assert kv["WENT_IDLE"] == "1", msg
    # Without the restart: ~450 ms (800 - 350).
    assert 650 <= int(kv["IDLE_AFTER_REMOVAL_MS"]) < 3500, msg
    assert kv["CONNECT_ATTEMPTS"] == "1", msg
    assert len(conns) == 1, msg
    assert len(conns[0]["requests"]) == 1, msg
    # Closed by the client's idle timeout (graceful GOAWAY).
    assert len(conns[0]["goaways"]) >= 1, msg


def test_client_idle_clock_counts_call_rejected_at_submission(certs, probe_bin):
    """client_idle_timeout = 800 ms. The connection comes up without a call;
    ~400 ms after READY a call whose per-call :authority the certificate
    does not cover is rejected UNAUTHENTICATED at submission (nothing is
    sent). That call still counts as activity: the connection idles out a
    full timeout after the rejection (~800 ms), not at 800 ms after READY
    (~400 ms after the rejection)."""
    with H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as srv:
        result = _run_probe(
            probe_bin, certs, srv.port, "idle_after_rejected_call",
            "--host", "127.0.0.1",
            "--idle-timeout-ms", "800",
            "--cancel-after-ms", "400",
            "--deadline-ms", "3000",
        )
        srv.wait_for_goaways(1, timeout=2.0)
        conns = srv.connections
    kv = _checked(result)
    msg = "conns={}{}".format(conns, _fail_msg(result))
    assert kv["READY"] == "1", msg
    assert kv["CALL_STATUS"] == str(_UNAUTHENTICATED), msg
    assert kv["CALL_ORIGIN"] == "local", msg
    assert "does not match SSL server name" in kv["CALL_MESSAGE"], msg
    assert 350 <= int(kv["REJECTED_AFTER_READY_MS"]) < 700, msg
    assert kv["STATE_AT_REJECTION"] == "READY", msg
    assert kv["WENT_IDLE"] == "1", msg
    # Without counting the rejected call: ~400 ms (800 - 400).
    assert 700 <= int(kv["IDLE_AFTER_REJECTION_MS"]) < 3000, msg
    assert kv["CONNECT_ATTEMPTS"] == "1", msg
    assert len(conns) == 1, msg
    # The rejected call never reached the wire.
    assert conns[0]["requests"] == [], msg
    assert len(conns[0]["goaways"]) >= 1, msg


def test_preferred_address_requires_settings(certs, probe_bin):
    """DNS yields [A, B]. Phase 1: A rejects, B serves, so B becomes the
    preferred address. Phase 2: B rejects and A completes TLS + ALPN h2 but
    never sends SETTINGS; the attempt fails at the connect timeout and A
    must NOT become preferred. Phase 3: B serves again; the next attempt
    tries B first and the wait-for-ready call succeeds quickly (were A
    preferred, every attempt would stall on A until the deadline)."""
    with H2TestServer(certs.cert, certs.key, mode="multi_conn_ok") as backend, \
            _ScriptedFrontend(default="reject", tls_certs=certs) as a, \
            _ScriptedFrontend(default="proxy", backend_port=backend.port,
                              hold_ms=300) as b:
        proc = _popen_probe(
            probe_bin, certs, b.port, "preferred_needs_settings",
            "--host", "127.0.0.1",
            "--addr-ports", "{},{}".format(a.port, b.port),
            "--connect-timeout-ms", "800",
            "--initial-backoff-ms", "100",
            "--max-backoff-ms", "200",
            "--jitter", "0",
            "--deadline-ms", "6000",
        )
        out = _read_lines_until(proc, lambda ln: ln.startswith("PHASE1_DONE=1"), 10.0)
        a.set_default("tls_hold")
        b.set_default("reject")
        proc.stdin.write("go\n")
        proc.stdin.flush()
        out = _read_lines_until(proc, lambda ln: ln.startswith("PHASE2_DONE=1"), 15.0, [out])
        b.set_default("proxy")
        proc.stdin.write("go\n")
        proc.stdin.flush()
        result = _communicate(proc, out)
        a_conns, b_conns = a.connections, b.connections
    kv = _checked(result)
    msg = "a={} b={}{}".format(a_conns, b_conns, _fail_msg(result))

    assert kv["CALL1_STATUS"] == str(_OK), msg
    assert kv["CONNECTION_LOST"] == "1", msg
    assert kv["CALL2_STATUS"] == str(_UNAVAILABLE), msg
    # A really completed TLS (it was reached and is a TLS+ALPN h2 peer).
    assert any(c["action"] == "tls_hold" and c["tls_done"] is not None for c in a_conns), msg
    assert kv["CALL3_STATUS"] == str(_OK), msg
    assert int(kv["CALL3_ELAPSED_MS"]) < 3000, msg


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
