#!/usr/bin/env python3
"""Disposable Linux CI relay: TLS bytes only, one upstream socket per client."""
import argparse
import ipaddress
import os
import socket
import socketserver
import threading


def copy_stream(source, destination):
    try:
        while chunk := source.recv(65536):
            destination.sendall(chunk)
        destination.shutdown(socket.SHUT_WR)
    except OSError:
        # An aborted connection must not stop other clients or strand a pump.
        for sock in (source, destination):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def bridge(client, upstream):
    outgoing = threading.Thread(target=copy_stream, args=(upstream, client))
    outgoing.start()
    copy_stream(client, upstream)
    outgoing.join()


class Relay(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 128

    def __init__(self, port, target, namespace_fd):
        self.target = (str(ipaddress.IPv4Address(target)), 2376)
        self.namespace_fd = namespace_fd
        super().__init__(("127.0.0.1", port), Handler)


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            # Only this worker thread enters the node namespace. The accepted
            # loopback socket remains in the runner's namespace.
            if self.server.namespace_fd is not None:
                os.setns(self.server.namespace_fd, os.CLONE_NEWNET)
            with socket.create_connection(self.server.target, timeout=5) as upstream:
                upstream.settimeout(None)
                bridge(self.request, upstream)
        except OSError as err:
            print(f"relay {self.server.server_address}: {err}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("node_pid", type=int)
    parser.add_argument("standalone_ip")
    parser.add_argument("swarm_ip")
    args = parser.parse_args()
    if not hasattr(os, "setns"):
        parser.error("Linux Python 3.12+ is required")
    with open(f"/proc/{args.node_pid}/ns/net", "rb") as namespace:
        with Relay(31112, args.standalone_ip, namespace.fileno()) as standalone, Relay(
            31111, args.swarm_ip, namespace.fileno()
        ) as swarm:
            threading.Thread(target=swarm.serve_forever, daemon=True).start()
            standalone.serve_forever()


if __name__ == "__main__":
    main()
