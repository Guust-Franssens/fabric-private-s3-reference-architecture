"""
purpose: Measure how long an idle TLS connection survives on a network path (for example a Private Link Service).
usage:   python scripts/tls_idle_probe.py --connect <ip-or-host> --port 9000 --sni <hostname> --idle 240 330 600 960
                                          [--keepalive 120] [--out result.json]

All connections are opened at the same moment, then each one is used for one HEAD request after its idle time. While
waiting, the script also watches every socket and records when the peer closed the connection (it cannot tell a FIN, an
RST and a TLS close_notify apart). A silent drop by the network shows up only at the HEAD request as a timeout. With
--keepalive each idle time is measured twice, once
without and once with TCP keepalives at that interval (Linux only). Certificates are not verified: this measures idle
behaviour, not trust. Any HTTP reply, even an error status, counts as alive. Standard library only.

Measure a service that does not close idle connections itself: RustFS, for example, closes them after 75 seconds,
which hides any shorter limit on the path. See docs/networking.md.
"""

import argparse
import json
import select
import socket
import ssl
import time


def open_connection(connect: str, port: int, sni: str, keepalive: int | None) -> ssl.SSLSocket:
    """Open a TLS connection, optionally with TCP keepalives, and leave it non-blocking for watching."""
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    raw = socket.create_connection((connect, port), timeout=30)
    if keepalive:
        raw.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, keepalive)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, keepalive)
    tls = context.wrap_socket(raw, server_hostname=sni)
    tls.setblocking(False)
    return tls


def watch(entry: dict, started: float) -> None:
    """Record the first close or reset seen on an idle connection.

    TLS 1.3 servers send session tickets after the handshake. They make the socket readable without application data,
    so the socket is non-blocking and "would block" means nothing happened.
    """
    try:
        data = entry["tls"].recv(1)
    except (ssl.SSLWantReadError, ssl.SSLWantWriteError, BlockingIOError):
        return
    except ssl.SSLZeroReturnError:
        entry["closed"] = f"peer closed the connection at {time.monotonic() - started:.0f}s"
    except (ConnectionResetError, ssl.SSLError, OSError) as exc:
        entry["closed"] = f"{type(exc).__name__} at {time.monotonic() - started:.0f}s"
    else:
        entry["closed"] = (
            f"peer closed the connection at {time.monotonic() - started:.0f}s"
            if not data
            else "unexpected data while idle"
        )


def request(entry: dict, sni: str, started: float) -> str:
    """Send one HEAD request on the connection and describe what came back."""
    if entry.get("closed"):
        return entry["closed"]
    tls = entry["tls"]
    try:
        tls.settimeout(30)
        tls.sendall(f"HEAD / HTTP/1.1\r\nHost: {sni}\r\nConnection: keep-alive\r\n\r\n".encode())
        reply = tls.recv(128)
    except (OSError, ssl.SSLError) as exc:
        return f"no answer at {time.monotonic() - started:.0f}s: {type(exc).__name__}"
    if not reply:
        return f"closed without reply at {time.monotonic() - started:.0f}s"
    return "alive: " + reply.split(b"\r\n", 1)[0].decode(errors="replace")


def main() -> None:
    """Open every connection at once, then test each one after its idle time."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--connect", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--sni", required=True)
    parser.add_argument("--idle", type=int, nargs="+", required=True)
    parser.add_argument("--keepalive", type=int)
    parser.add_argument("--out")
    args = parser.parse_args()

    entries = []
    for idle in args.idle:
        for keepalive in (None, args.keepalive) if args.keepalive else (None,):
            tls = open_connection(args.connect, args.port, args.sni, keepalive)
            entries.append({"idle": idle, "keepalive": keepalive, "tls": tls})
    started = time.monotonic()
    results = []
    for entry in sorted(entries, key=lambda e: e["idle"]):
        while time.monotonic() - started < entry["idle"]:
            waiting = [e["tls"] for e in entries if not e.get("closed") and not e.get("done")]
            if not waiting:
                time.sleep(1.0)
                continue
            ready, _, _ = select.select(waiting, [], [], 1.0)
            for e in entries:
                if e["tls"] in ready and not e.get("closed"):
                    watch(e, started)
        outcome = request(entry, args.sni, started)
        entry["done"] = True
        results.append({"idle_s": entry["idle"], "keepalive_s": entry["keepalive"], "outcome": outcome})
        print(json.dumps(results[-1]), flush=True)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as stream:
            json.dump({"via": args.connect, "port": args.port, "results": results}, stream)


if __name__ == "__main__":
    main()
