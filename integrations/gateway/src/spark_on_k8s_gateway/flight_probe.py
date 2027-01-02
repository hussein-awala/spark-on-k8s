"""Check both TLS handshakes without admitting a Spark session or mounting an operator credential."""

from __future__ import annotations

import socket
import ssl
import sys


def check(host, port, name, trust, *, leaf=False):
    context = ssl.create_default_context(cafile=trust)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    if leaf:
        # The listener presents the mounted certificate, which need not be a CA.
        context.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
    context.set_alpn_protocols(["h2"])
    with socket.create_connection((host, port), timeout=2) as raw:
        with context.wrap_socket(raw, server_hostname=name) as connection:
            if connection.selected_alpn_protocol() != "h2":
                raise OSError("HTTP/2 unavailable")


def main():
    listener, gateway = sys.argv[1:]
    try:
        check("127.0.0.1", 31337, listener, "/etc/gateway/tls/tls.crt", leaf=True)
        check(gateway, 15002, gateway, "/etc/flight/upstream/ca.crt")
    except OSError:
        sys.exit("Flight SQL listener or upstream TLS unavailable")


if __name__ == "__main__":
    main()
