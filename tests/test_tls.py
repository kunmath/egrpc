"""egrpc TLS tests: M1 acceptance (TLS connect + ALPN h2 negotiation, design
doc §8, M1) plus TLS 1.2 cipher hardening, hostname verification, in-memory
mTLS through SslCredentialsOptions, and the SSL target name override.
"""

import os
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
