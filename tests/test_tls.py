"""egrpc TLS tests: M1 acceptance (TLS connect + ALPN h2 negotiation, design
doc §8, M1) plus TLS 1.2 cipher hardening, hostname verification, in-memory
mTLS through SslCredentialsOptions, and the SSL target name override.
"""

import os
import socket
import ssl
import subprocess

import pytest

from conftest import Certs, require_test_binary
from server.route_guide_server import RouteGuideTestServer
from server.tls_test_server import TlsTestServer

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def test_alpn_h2_negotiated(certs, run_probe):
    with TlsTestServer(certs.cert, certs.key, alpn_protocols=["h2"]) as srv:
        result = run_probe("localhost", srv.port, "--ca", certs.cert)
    assert result.returncode == 0, result.stderr
    assert "CONNECTED alpn=h2" in result.stdout


def test_server_alpn_http11_fails_cleanly(certs, run_probe):
    with TlsTestServer(certs.cert, certs.key, alpn_protocols=["http/1.1"]) as srv:
        result = run_probe("localhost", srv.port, "--ca", certs.cert)
    assert result.returncode == 1, result.stdout
    assert "did not negotiate HTTP/2 via ALPN" in result.stderr


def test_server_without_alpn_fails_cleanly(certs, run_probe):
    with TlsTestServer(certs.cert, certs.key, alpn_protocols=None) as srv:
        result = run_probe("localhost", srv.port, "--ca", certs.cert)
    assert result.returncode == 1, result.stdout
    assert "did not negotiate HTTP/2 via ALPN" in result.stderr


def test_untrusted_cert_fails_with_handshake_detail(certs, run_probe):
    with TlsTestServer(certs.cert, certs.key, alpn_protocols=["h2"]) as srv:
        result = run_probe("localhost", srv.port)
    assert result.returncode == 1, result.stdout
    assert "certificate verification failed" in result.stderr


# --- TLS hardening, hostname verification, in-memory mTLS, name override ----

_OK = 0
_INTERNAL = 13
_UNAVAILABLE = 14
_UNAUTHENTICATED = 16
_SHIM_TIMEOUT_S = 30


def _openssl(*args):
    subprocess.run(["openssl", *args], check=True, capture_output=True)


@pytest.fixture(scope="module")
def shim_tls_bin():
    """Absolute path to the compiled egrpc_shim_tls_probe binary."""
    build_dir = os.environ.get("EGRPC_BUILD_DIR") or os.path.join(_REPO_ROOT, "build")
    path = os.path.join(build_dir, "tests", "integration", "egrpc_shim_tls_probe")
    require_test_binary(
        path,
        "build the project first: cmake -S . -B build && cmake --build build -j",
    )
    return path


@pytest.fixture(scope="module")
def dns_name_certs(tmp_path_factory):
    """Self-signed cert whose only SAN is DNS:foo.test.example."""
    d = tmp_path_factory.mktemp("dnsname")
    cert, key = str(d / "cert.pem"), str(d / "key.pem")
    _openssl("req", "-x509", "-newkey", "rsa:2048", "-keyout", key, "-out", cert,
             "-days", "2", "-nodes", "-subj", "/CN=foo.test.example",
             "-addext", "subjectAltName=DNS:foo.test.example")
    return Certs(cert=cert, key=key)


@pytest.fixture(scope="module")
def multi_san_certs(tmp_path_factory):
    """Self-signed cert for localhost / 127.0.0.1 plus DNS:alt.test.example."""
    d = tmp_path_factory.mktemp("multisan")
    cert, key = str(d / "cert.pem"), str(d / "key.pem")
    _openssl("req", "-x509", "-newkey", "rsa:2048", "-keyout", key, "-out", cert,
             "-days", "2", "-nodes", "-subj", "/CN=localhost",
             "-addext",
             "subjectAltName=DNS:localhost,IP:127.0.0.1,DNS:alt.test.example")
    return Certs(cert=cert, key=key)


def _self_signed(tmp_path_factory, label, subj, san=None):
    d = tmp_path_factory.mktemp(label)
    cert, key = str(d / "cert.pem"), str(d / "key.pem")
    extra = ["-addext", "subjectAltName=" + san] if san else []
    _openssl("req", "-x509", "-newkey", "rsa:2048", "-keyout", key, "-out", cert,
             "-days", "2", "-nodes", "-subj", subj, *extra)
    return Certs(cert=cert, key=key)


@pytest.fixture(scope="module")
def san_ip_only_certs(tmp_path_factory):
    """CN=localhost, but the only SAN is IP:127.0.0.1."""
    return _self_signed(tmp_path_factory, "sanip", "/CN=localhost", "IP:127.0.0.1")


@pytest.fixture(scope="module")
def cn_only_certs(tmp_path_factory):
    """CN=localhost and no subjectAltName extension at all."""
    return _self_signed(tmp_path_factory, "cnonly", "/CN=localhost")


@pytest.fixture(scope="module")
def partial_wildcard_certs(tmp_path_factory):
    """SANs: DNS:f*.test.example (partial wildcard) and IP:127.0.0.1."""
    return _self_signed(tmp_path_factory, "pwild", "/CN=partial-wildcard",
                        "DNS:f*.test.example,IP:127.0.0.1")


@pytest.fixture(scope="module")
def mtls_certs(tmp_path_factory):
    """A CA, a server cert (localhost / 127.0.0.1) and a client cert it signed."""
    d = tmp_path_factory.mktemp("mtls")
    p = {k: str(d / k) for k in (
        "ca.pem", "ca.key", "srv.key", "srv.csr", "srv.pem", "srv.ext",
        "cli.key", "cli.csr", "cli.pem")}
    _openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
             "-keyout", p["ca.key"], "-out", p["ca.pem"], "-subj", "/CN=egrpc-test-ca")
    with open(p["srv.ext"], "w") as fh:
        fh.write("subjectAltName=DNS:localhost,IP:127.0.0.1\n")
    for who, cn in (("srv", "localhost"), ("cli", "egrpc-test-client")):
        _openssl("req", "-newkey", "rsa:2048", "-nodes",
                 "-keyout", p[who + ".key"], "-out", p[who + ".csr"],
                 "-subj", "/CN=" + cn)
        extra = ["-extfile", p["srv.ext"]] if who == "srv" else []
        _openssl("x509", "-req", "-in", p[who + ".csr"], "-CA", p["ca.pem"],
                 "-CAkey", p["ca.key"], "-CAcreateserial", "-days", "2",
                 "-out", p[who + ".pem"], *extra)
    return p


def _run_shim(shim_tls_bin, target, *extra_args):
    result = subprocess.run(
        [shim_tls_bin, "--target", target, "--deadline-ms", "10000", *extra_args],
        capture_output=True, text=True, timeout=_SHIM_TIMEOUT_S,
    )
    msg = "\n--- stdout ---\n{}\n--- stderr ---\n{}".format(result.stdout, result.stderr)
    assert result.returncode == 0, msg
    status = next(ln for ln in result.stdout.splitlines() if ln.startswith("STATUS "))
    code = int(status.split("code=")[1].split(" ")[0])
    if "local=" in status:
        msg += "\nlocal={}".format(status.split("local=")[1].split(" ")[0])
    message = status.split("message=", 1)[1]
    return code, message, result.stdout, msg


def test_trusted_ca_wrong_hostname_fails_unavailable(shim_tls_bin, dns_name_certs):
    """CA trusted, but the cert's SAN (foo.test.example) does not cover localhost."""
    c = dns_name_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        code, message, _, msg = _run_shim(
            shim_tls_bin, "localhost:{}".format(srv.port), "--ca", c.cert)
    assert code == _UNAVAILABLE, msg
    assert "certificate verification failed" in message, msg


def test_tls12_cbc_only_server_fails_handshake(certs, run_probe):
    """Only ECDHE+AEAD suites are offered for TLS 1.2: a CBC-only server is refused."""
    with TlsTestServer(certs.cert, certs.key, alpn_protocols=["h2"],
                       maximum_version=ssl.TLSVersion.TLSv1_2,
                       ciphers="ECDHE-RSA-AES128-SHA256") as srv:
        result = run_probe("localhost", srv.port, "--ca", certs.cert)
    assert result.returncode == 1, result.stdout
    assert "TLS handshake with 'localhost' failed" in result.stderr, result.stderr
    assert "handshake failure" in result.stderr, result.stderr


def test_tls12_aead_server_still_connects(certs, run_probe):
    """Control for the CBC test: TLS 1.2 with an ECDHE-RSA-AES128-GCM suite works."""
    with TlsTestServer(certs.cert, certs.key, alpn_protocols=["h2"],
                       maximum_version=ssl.TLSVersion.TLSv1_2,
                       ciphers="ECDHE-RSA-AES128-GCM-SHA256") as srv:
        result = run_probe("localhost", srv.port, "--ca", certs.cert)
    assert result.returncode == 0, result.stderr
    assert "CONNECTED alpn=h2" in result.stdout


def test_in_memory_mtls_via_ssl_credentials(shim_tls_bin, mtls_certs):
    p = mtls_certs
    with RouteGuideTestServer(p["srv.pem"], p["srv.key"], root_ca_file=p["ca.pem"]) as srv:
        target = "localhost:{}".format(srv.port)
        code, _, out, msg = _run_shim(
            shim_tls_bin, target, "--ca", p["ca.pem"],
            "--client-cert", p["cli.pem"], "--client-key", p["cli.key"])
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg

        # Without a client certificate the server rejects the connection.
        code, _, _, msg = _run_shim(shim_tls_bin, target, "--ca", p["ca.pem"])
        assert code == _UNAVAILABLE, msg


def test_ssl_target_name_override_verifies_dns_name(shim_tls_bin, dns_name_certs):
    c = dns_name_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "127.0.0.1:{}".format(srv.port)
        code, _, out, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert,
            "--ssl-target-name-override", "foo.test.example")
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg

        # Control: without the override, 127.0.0.1 is not in the cert's SANs.
        code, message, _, msg = _run_shim(shim_tls_bin, target, "--ca", c.cert)
        assert code == _UNAVAILABLE, msg
        assert "certificate verification failed" in message, msg


def test_default_authority_host_becomes_tls_name(shim_tls_bin, dns_name_certs):
    """GRPC_ARG_DEFAULT_AUTHORITY without an SSL override: its host (port
    stripped) is also the SNI / verification name, like upstream. Connecting
    to 127.0.0.1 (not in the cert) with default authority
    "foo.test.example:<port>" (in the cert) succeeds."""
    c = dns_name_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "127.0.0.1:{}".format(srv.port)
        code, _, out, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert,
            "--default-authority", "foo.test.example:{}".format(srv.port))
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg

        # Without a port too.
        code, _, _, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert, "--default-authority", "foo.test.example")
        assert code == _OK, msg

        # A default authority the cert does not cover fails verification.
        code, message, _, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert,
            "--default-authority", "bar.test.example:{}".format(srv.port))
        assert code == _UNAVAILABLE, msg
        assert "certificate verification failed" in message, msg


def test_call_authority_must_be_covered_by_server_cert(shim_tls_bin, multi_san_certs):
    """ClientContext::set_authority (upstream check_call_host): the per-call
    host must be covered by the verified server certificate. A SAN other
    than the channel's TLS name is fine; an uncovered host fails the call
    locally with UNAUTHENTICATED before it reaches the wire."""
    c = multi_san_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "localhost:{}".format(srv.port)
        for authority in ("alt.test.example:443", "alt.test.example",
                          "127.0.0.1:{}".format(srv.port), "localhost:1"):
            code, _, out, msg = _run_shim(
                shim_tls_bin, target, "--ca", c.cert, "--call-authority", authority)
            assert code == _OK, (authority, msg)
            assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg

        for authority, host in (("evil.test.example:443", "evil.test.example"),
                                ("[::1]:443", "::1"),
                                ("sub.alt.test.example", "sub.alt.test.example")):
            code, message, _, msg = _run_shim(
                shim_tls_bin, target, "--ca", c.cert, "--call-authority", authority)
            assert code == _UNAUTHENTICATED, (authority, msg)
            assert 'call host "{}" does not match SSL server name'.format(host) in message, msg
            assert "local=1" in msg, msg


def test_call_authority_with_control_chars_fails_locally(shim_tls_bin, multi_san_certs):
    c = multi_san_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "localhost:{}".format(srv.port)
        for authority in ("bad\x01host", "alt.test.example\x7f", "tab\thost"):
            code, message, _, msg = _run_shim(
                shim_tls_bin, target, "--ca", c.cert, "--call-authority", authority)
            assert code == _INTERNAL, (authority, msg)
            assert "control characters" in message, msg
            assert "local=1" in msg, msg


# --- Certificate name matching (upstream tsi_ssl_peer_matches_name) ----------


def test_cn_ignored_when_cert_has_san(shim_tls_bin, san_ip_only_certs):
    """CN=localhost with only SAN IP:127.0.0.1: the CN is not consulted when
    any SAN is present, so "localhost" fails the handshake (hostname
    mismatch) and is not an acceptable per-call authority on the IP-target
    connection either. The IP SAN itself works."""
    c = san_ip_only_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        code, message, _, msg = _run_shim(
            shim_tls_bin, "localhost:{}".format(srv.port), "--ca", c.cert)
        assert code == _UNAVAILABLE, msg
        assert "certificate verification failed: hostname mismatch" in message, msg

        target = "127.0.0.1:{}".format(srv.port)
        code, _, out, msg = _run_shim(shim_tls_bin, target, "--ca", c.cert)
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg

        code, message, _, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert, "--call-authority", "localhost")
        assert code == _UNAUTHENTICATED, msg
        assert 'call host "localhost" does not match SSL server name' in message, msg
        assert "local=1" in msg, msg


def test_cn_used_when_cert_has_no_san(shim_tls_bin, cn_only_certs):
    """A certificate without any subjectAltName still verifies by its CN."""
    c = cn_only_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        code, _, out, msg = _run_shim(
            shim_tls_bin, "localhost:{}".format(srv.port), "--ca", c.cert)
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg


def test_partial_wildcard_san_never_matches(shim_tls_bin, partial_wildcard_certs):
    """SAN DNS:f*.test.example must not cover foo.test.example (no partial
    wildcards), neither as the TLS name nor as a per-call authority."""
    c = partial_wildcard_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "127.0.0.1:{}".format(srv.port)
        code, message, _, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert,
            "--ssl-target-name-override", "foo.test.example")
        assert code == _UNAVAILABLE, msg
        assert "certificate verification failed" in message, msg

        code, message, _, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert, "--call-authority", "foo.test.example")
        assert code == _UNAUTHENTICATED, msg
        assert 'call host "foo.test.example" does not match SSL server name' in message, msg


def _check_call_authorities(shim_tls_bin, c, target, channel_args, ok, denied):
    for authority in ok:
        code, _, out, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert, *channel_args, "--call-authority", authority)
        assert code == _OK, (authority, msg)
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg
    for authority, host in denied:
        code, message, _, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert, *channel_args, "--call-authority", authority)
        assert code == _UNAUTHENTICATED, (authority, msg)
        assert 'call host "{}" does not match SSL server name'.format(host) in message, msg
        assert "local=1" in msg, msg


def test_call_authority_with_name_override_only(shim_tls_bin, dns_name_certs):
    """Upstream SslCheckCallHost with an SSL target name override and no
    default authority: the security connector's target name is the override
    itself (upstream makes it the default authority), so the original channel
    target host is NOT admitted unless the cert (SAN foo.test.example only)
    covers it."""
    c = dns_name_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "127.0.0.1:{}".format(srv.port)
        _check_call_authorities(
            shim_tls_bin, c, target,
            ["--ssl-target-name-override", "foo.test.example"],
            ok=("foo.test.example", "foo.test.example:443"),
            denied=(("127.0.0.1", "127.0.0.1"),
                    (target, "127.0.0.1"),
                    ("localhost:{}".format(srv.port), "localhost"),
                    ("bar.test.example", "bar.test.example")),
        )


def test_call_authority_target_name_is_default_authority_host_with_override(
    shim_tls_bin, dns_name_certs
):
    """Override + GRPC_ARG_DEFAULT_AUTHORITY: the security connector's target
    name is the default authority's host, so that host (not the channel
    target host) is the admitted per-call :authority."""
    c = dns_name_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "127.0.0.1:{}".format(srv.port)
        channel_args = ["--ssl-target-name-override", "foo.test.example",
                        "--default-authority", "alias.test.example:{}".format(srv.port)]
        _check_call_authorities(
            shim_tls_bin, c, target, channel_args,
            ok=("alias.test.example", "foo.test.example"),
            denied=(("alias.test.example:{}".format(srv.port), "alias.test.example"),
                    ("127.0.0.1", "127.0.0.1"),
                    (target, "127.0.0.1")),
        )

        # Upstream SslCheckCallHost also checks the channel's default
        # :authority ("alias.test.example:<port>": not the raw target name,
        # not in the cert), so a call without set_authority fails too.
        code, message, _, msg = _run_shim(shim_tls_bin, target, "--ca", c.cert, *channel_args)
        assert code == _UNAUTHENTICATED, msg
        assert 'call host "alias.test.example" does not match SSL server name' in message, msg
        assert "local=1" in msg, msg


def test_default_authority_is_checked_against_server_cert(shim_tls_bin, dns_name_certs):
    """The call-host check runs on the channel default :authority as well:
    one whose host the certificate covers works with and without an SSL
    target name override (and with the override alone, whose name becomes
    the default authority)."""
    c = dns_name_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "127.0.0.1:{}".format(srv.port)
        for channel_args in (
            ["--ssl-target-name-override", "foo.test.example",
             "--default-authority", "foo.test.example:{}".format(srv.port)],
            ["--ssl-target-name-override", "foo.test.example",
             "--default-authority", "foo.test.example"],
            ["--ssl-target-name-override", "foo.test.example"],
            ["--default-authority", "foo.test.example:{}".format(srv.port)],
        ):
            code, _, out, msg = _run_shim(shim_tls_bin, target, "--ca", c.cert, *channel_args)
            assert code == _OK, (channel_args, msg)
            assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg


def test_plain_channel_default_authority_passes_call_host_check(
    shim_tls_bin, multi_san_certs
):
    """No override and no default authority: the default :authority is the
    target's host:port, which the connection was verified against -- DNS
    and IP targets alike."""
    c = multi_san_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        for target in ("localhost:{}".format(srv.port), "127.0.0.1:{}".format(srv.port)):
            code, _, out, msg = _run_shim(shim_tls_bin, target, "--ca", c.cert)
            assert code == _OK, (target, msg)
            assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg


def test_trailing_root_dot_is_the_same_host(shim_tls_bin, multi_san_certs):
    """A fully qualified name's terminal root dot names the same host: target
    "localhost." connects to a server whose certificate covers "localhost"
    (SNI and verification use "localhost"), its default :authority passes
    the call-host check, and a per-call "localhost." / "alt.test.example."
    authority is admitted. The dot does not make an uncovered host pass."""
    c = multi_san_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        code, _, out, msg = _run_shim(
            shim_tls_bin, "localhost.:{}".format(srv.port), "--ca", c.cert)
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg

        _check_call_authorities(
            shim_tls_bin, c, "localhost:{}".format(srv.port), [],
            ok=("localhost.", "localhost.:{}".format(srv.port), "alt.test.example."),
            denied=(("evil.test.example.", "evil.test.example."),),
        )


def test_call_authority_target_host_not_admitted_without_override(
    shim_tls_bin, dns_name_certs
):
    """GRPC_ARG_DEFAULT_AUTHORITY alone (no override) makes its host the TLS
    name, but grants no exception: the channel target host is admitted per
    call only if the certificate covers it (it does not here)."""
    c = dns_name_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "127.0.0.1:{}".format(srv.port)
        _check_call_authorities(
            shim_tls_bin, c, target,
            ["--default-authority", "foo.test.example:{}".format(srv.port)],
            ok=("foo.test.example",),
            denied=(("127.0.0.1", "127.0.0.1"), (target, "127.0.0.1")),
        )

        # Without the override the original target is just an uncovered
        # host: the connection itself fails verification.
        code, _, _, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert, "--call-authority", target)
        assert code == _UNAVAILABLE, msg


# --- Certificate-side name forms (upstream does_entry_match_name) ------------


@pytest.fixture(scope="module")
def root_dot_san_certs(tmp_path_factory):
    """The only SAN is DNS:localhost. (terminal root dot on the cert side)."""
    return _self_signed(tmp_path_factory, "rootdot", "/CN=unrelated", "DNS:localhost.")


@pytest.fixture(scope="module")
def other_name_san_certs(tmp_path_factory):
    """CN=localhost and a single otherName SAN entry."""
    return _self_signed(tmp_path_factory, "othername", "/CN=localhost",
                        "otherName:1.2.3.4;UTF8:egrpc-test")


def test_cert_side_root_dot_matches_bare_name(shim_tls_bin, root_dot_san_certs):
    """A certificate entry "localhost." covers target "localhost": upstream
    drops a terminal dot from both the name and each certificate entry."""
    c = root_dot_san_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        code, _, out, msg = _run_shim(
            shim_tls_bin, "localhost:{}".format(srv.port), "--ca", c.cert)
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg


def test_other_name_san_disables_cn_fallback(shim_tls_bin, other_name_san_certs):
    """Any SAN entry -- an otherName too -- means the CN is not consulted:
    CN=localhost does not verify "localhost"."""
    c = other_name_san_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        code, message, _, msg = _run_shim(
            shim_tls_bin, "localhost:{}".format(srv.port), "--ca", c.cert)
    assert code == _UNAVAILABLE, msg
    assert "certificate verification failed: hostname mismatch" in message, msg


# --- ClientContext::peer(), grpc::Version(), ignored args, target checks -----


def _line_value(out, prefix):
    line = next(ln for ln in out.splitlines() if ln.startswith(prefix + " "))
    return line.split("=", 1)[1]


def test_peer_and_version_after_calls(shim_tls_bin, multi_san_certs):
    """ClientContext::peer() is empty before the call and upstream's
    "ipv4:<ip>:<port>" after a unary call and after a stream's Finish();
    debug_error_string() is empty; grpc::Version() names the mirrored
    upstream version. The ignored channel args (LB policy, service config,
    gzip compression) are accepted and change nothing."""
    c = multi_san_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "127.0.0.1:{}".format(srv.port)
        want = "ipv4:127.0.0.1:{}".format(srv.port)
        for extra in ([], ["--ignored-args", "1"]):
            code, _, out, msg = _run_shim(
                shim_tls_bin, target, "--ca", c.cert, "--stream", "1", *extra)
            assert code == _OK, msg
            assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg
            assert _line_value(out, "VERSION") == "1.85.4-egrpc-0.1.0", msg
            assert _line_value(out, "PEER_BEFORE") == "", msg
            assert _line_value(out, "PEER") == want, msg
            assert _line_value(out, "DEBUG_ERROR_STRING") == "", msg
            assert "STREAM_STATUS code=0 features=5" in out.splitlines(), msg
            assert _line_value(out, "STREAM_PEER") == want, msg


def _ipv6_loopback_available():
    try:
        with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as s:
            s.bind(("::1", 0))
        return True
    except OSError:
        return False


@pytest.fixture(scope="module")
def ipv6_loopback_certs(tmp_path_factory):
    """SAN IP:::1 only."""
    return _self_signed(tmp_path_factory, "ipv6lo", "/CN=ipv6-loopback", "IP:::1")


@pytest.mark.skipif(not _ipv6_loopback_available(), reason="IPv6 loopback unavailable")
def test_peer_over_ipv6_uses_upstream_uri_form(shim_tls_bin, ipv6_loopback_certs):
    """Over IPv6, peer() is upstream's URI form with percent-encoded
    brackets: "ipv6:%5B::1%5D:<port>", for unary calls and streams."""
    c = ipv6_loopback_certs
    with RouteGuideTestServer(c.cert, c.key, host="[::1]") as srv:
        code, _, out, msg = _run_shim(
            shim_tls_bin, "[::1]:{}".format(srv.port), "--ca", c.cert, "--stream", "1")
    want = "ipv6:%5B::1%5D:{}".format(srv.port)
    assert code == _OK, msg
    assert _line_value(out, "PEER") == want, msg
    assert _line_value(out, "STREAM_PEER") == want, msg


def test_peer_falls_back_to_target_when_never_connected(shim_tls_bin, certs):
    """A call that never reaches a connection (nothing listens) reports the
    channel target as its peer, as upstream."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    target = "127.0.0.1:{}".format(port)
    code, _, out, msg = _run_shim(
        shim_tls_bin, target, "--ca", certs.cert, "--deadline-ms", "3000")
    assert code == _UNAVAILABLE, msg
    assert _line_value(out, "PEER") == target, msg


@pytest.mark.parametrize("target", [
    "local host:443", "bad\thost:443", "a/b:443", "bad\x01host",
    # Brackets must hold an IPv6 literal (upstream SplitHostPort).
    "[localhost]:443", "[127.0.0.1]:443",
])
def test_malformed_target_is_invalid_argument_and_has_no_peer(shim_tls_bin, certs, target):
    """Hosts with ASCII controls, whitespace or '/', and brackets around a
    non-IPv6 host, give a lame channel failing every call INVALID_ARGUMENT
    locally; peer() stays empty."""
    code, message, out, msg = _run_shim(shim_tls_bin, target, "--ca", certs.cert)
    assert code == 3, msg
    assert "unsupported channel target" in message, msg
    assert "local=1" in msg, msg
    assert _line_value(out, "PEER") == "", msg


def test_malformed_bracketed_call_authority_fails_call_host_check(shim_tls_bin, multi_san_certs):
    """Upstream SplitHostPort: a bracketed authority must be an IPv6 literal,
    optionally followed by ":port". "[localhost]:443" or "[::1]garbage" has
    no valid host, so the call-host check fails the call UNAUTHENTICATED
    locally, even though the certificate covers localhost; a well-formed
    authority on the same channel works."""
    c = multi_san_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "localhost:{}".format(srv.port)
        for authority in ("[localhost]:443", "[localhost]", "[localhost]garbage",
                          "[::1]garbage", "[::1"):
            code, message, _, msg = _run_shim(
                shim_tls_bin, target, "--ca", c.cert, "--call-authority", authority)
            assert code == _UNAUTHENTICATED, (authority, msg)
            assert 'call host "" does not match SSL server name' in message, msg
            assert "local=1" in msg, msg
        code, _, out, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert, "--call-authority", "localhost:443")
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg


def test_call_credentials_composite_and_per_call_end_to_end(shim_tls_bin, multi_san_certs):
    """CompositeChannelCredentials (AccessTokenCredentials +
    MetadataCredentialsFromPlugin) and per-call ClientContext::set_credentials
    deliver expected auth metadata on the wire for both unary and streaming
    RPCs against an unmodified upstream grpcio server."""
    c = multi_san_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "localhost:{}".format(srv.port)
        code, _, out, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert,
            "--access-token", "chan-jwt",
            "--plugin-token", "plug-secret",
            "--call-token", "rpc-jwt",
            "--steady-deadline", "1",
            "--stream", "1",
        )
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg
        assert "STREAM_STATUS code=0 features=5" in out.splitlines(), msg

        by_method = {}
        for method, md in srv.received_metadata:
            by_method.setdefault(method, []).append(md)

        assert "GetFeature" in by_method and "ListFeatures" in by_method
        unary_md = by_method["GetFeature"][0]
        assert ("authorization", "Bearer chan-jwt") in unary_md
        assert ("authorization", "Bearer rpc-jwt") in unary_md
        assert ("x-plugin-token", "plug-secret") in unary_md
        assert ("x-plugin-service-url",
                "https://localhost:{}/routeguide.RouteGuide".format(srv.port)) in unary_md
        assert ("x-plugin-method", "GetFeature") in unary_md

        stream_md = by_method["ListFeatures"][0]
        assert ("authorization", "Bearer chan-jwt") in stream_md
        assert ("authorization", "Bearer rpc-jwt") not in stream_md
        assert ("x-plugin-token", "plug-secret") in stream_md
        assert ("x-plugin-method", "ListFeatures") in stream_md


def test_channel_config_inline_mtls_and_call_credentials(shim_tls_bin, mtls_certs):
    """egrpc::ChannelConfig inline PEM mTLS + call_credentials works
    end-to-end against an mTLS-enforcing grpcio server."""
    with RouteGuideTestServer(mtls_certs["srv.pem"], mtls_certs["srv.key"],
                              root_ca_file=mtls_certs["ca.pem"]) as srv:
        target = "127.0.0.1:{}".format(srv.port)
        code, _, out, msg = _run_shim(
            shim_tls_bin, target,
            "--ca", mtls_certs["ca.pem"],
            "--client-cert", mtls_certs["cli.pem"],
            "--client-key", mtls_certs["cli.key"],
            "--use-channel-config", "1",
            "--access-token", "device-token-123",
        )
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg
        unary_md = srv.received_metadata[0][1]
        assert ("authorization", "Bearer device-token-123") in unary_md


def test_channel_config_authority_and_ssl_override(shim_tls_bin, dns_name_certs):
    """egrpc::ChannelConfig ssl_target_name_override and default_authority
    match CreateCustomChannel precedence end-to-end."""
    c = dns_name_certs
    with RouteGuideTestServer(c.cert, c.key) as srv:
        target = "127.0.0.1:{}".format(srv.port)
        # Override alone verifies foo.test.example and becomes default :authority.
        code, _, out, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert,
            "--use-channel-config", "1",
            "--ssl-target-name-override", "foo.test.example",
        )
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg

        # default_authority alone also becomes TLS name.
        code, _, out, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert,
            "--use-channel-config", "1",
            "--default-authority", "foo.test.example:{}".format(srv.port),
        )
        assert code == _OK, msg
        assert "FEATURE name=egrpc-test-feature" in out.splitlines(), msg

        # Uncovered default_authority with port fails call-host check UNAUTHENTICATED.
        code, message, _, msg = _run_shim(
            shim_tls_bin, target, "--ca", c.cert,
            "--use-channel-config", "1",
            "--ssl-target-name-override", "foo.test.example",
            "--default-authority", "alias.test.example:{}".format(srv.port),
        )
        assert code == _UNAUTHENTICATED, msg
        assert 'call host "alias.test.example" does not match SSL server name' in message, msg


@pytest.mark.parametrize("max_ver", [ssl.TLSVersion.TLSv1_3, ssl.TLSVersion.TLSv1_2])
def test_tls_session_resumption_across_reconnects(certs, run_probe, max_ver):
    """Reusing TlsClientContext across 3 connections resumes on both the 2nd
    and 3rd handshakes under both TLS 1.3 (NewSessionTicket) and TLS 1.2
    (SSL_get1_session retention), while preserving ALPN h2 and cached
    PeerMatchesHost verification."""
    with TlsTestServer(certs.cert, certs.key, alpn_protocols=["h2"],
                       maximum_version=max_ver) as srv:
        result = run_probe("localhost", srv.port, "--ca", certs.cert, "--resume-check")
    assert result.returncode == 0, result.stderr
    assert "CONNECTED alpn=h2 reused=0,1,1" in result.stdout, result.stdout


def test_tls_failed_hostname_or_alpn_never_caches_session(certs, run_probe):
    """A session received during a handshake that fails post-handshake
    hostname verification or ALPN h2 negotiation must be discarded and never
    cached in TlsClientContext."""
    with TlsTestServer(certs.cert, certs.key, alpn_protocols=["h2"]) as srv:
        result = run_probe(
            "localhost", srv.port, "--ca", certs.cert,
            "--resume-reject-check", "--reject-server-name", "wrong.test.invalid",
        )
    assert result.returncode == 0, result.stderr
    assert "REJECTED cached=0 next_reused=0" in result.stdout, result.stdout
    assert "hostname mismatch" in result.stdout, result.stdout

    with TlsTestServer(certs.cert, certs.key, alpn_protocols=["http/1.1"]) as srv:
        result = run_probe(
            "localhost", srv.port, "--ca", certs.cert, "--resume-reject-check",
        )
    assert result.returncode == 0, result.stderr
    assert "REJECTED cached=0 next_reused=-1" in result.stdout, result.stdout
    assert "ALPN" in result.stdout, result.stdout
