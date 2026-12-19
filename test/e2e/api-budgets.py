#!/usr/bin/env python3
"""Bounded requests and streaming capacity against a disposable mTLS daemon."""
import http.client
import json
import socket
import ssl
import sys
import time
from pathlib import Path

PORT = int(sys.argv[1])
CERTS = Path(sys.argv[2])
CTX = ssl.create_default_context(cafile=str(CERTS / "ca.pem"))
CTX.load_cert_chain(str(CERTS / "cert.pem"), str(CERTS / "key.pem"))
HOST = "127.0.0.1"


def request(method, path, body=None):
    conn = http.client.HTTPSConnection(HOST, PORT, context=CTX, timeout=10)
    try:
        conn.request(method, path, body=body, headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def ping():
    assert request("GET", "/_ping") == (200, b"OK")


def missing(name):
    assert request("GET", "/volumes/" + name)[0] == 404


ping()
# Send one byte over the JSON budget without requesting a large Kubernetes object.
body = b'{"Name":"budget-oversized"}'
body += b" " * ((4 << 20) + 1 - len(body))
status, payload = request("POST", "/volumes/create", body)
assert status == 400 and b"JSON request exceeds" in payload, (status, payload[:200])
missing("budget-oversized")
print("PASS oversized JSON refused without creating a volume")

# A complete JSON prefix is not sufficient: the advertised body must finish.
raw = socket.create_connection((HOST, PORT), timeout=10)
with CTX.wrap_socket(raw, server_hostname=HOST) as slow:
    slow.settimeout(75)
    prefix = b'{"Name":"budget-incomplete"}'
    start = time.monotonic()
    slow.sendall(
        b"POST /volumes/create HTTP/1.1\r\nHost: 127.0.0.1\r\n"
        b"Content-Type: application/json\r\nConnection: close\r\n"
        + f"Content-Length: {len(prefix) + 10}\r\n\r\n".encode()
        + prefix
    )
    ping()
    resp = http.client.HTTPResponse(slow)
    resp.begin()
    payload = resp.read()
    elapsed = time.monotonic() - start
    assert resp.status == 400 and b"timeout" in payload.lower(), (resp.status, payload[:200])
    assert 55 <= elapsed <= 75, elapsed
missing("budget-incomplete")
ping()
print("PASS stalled request timed out without creating a volume")

streams = []


def event_stream():
    conn = http.client.HTTPSConnection(HOST, PORT, context=CTX, timeout=10)
    try:
        conn.request("GET", "/events")
        response = conn.getresponse()
        return conn, response
    except BaseException:
        conn.close()
        raise


try:
    for _ in range(16):
        conn, resp = event_stream()
        streams.append((conn, resp))
        assert resp.status == 200, resp.status
    conn, resp = event_stream()
    try:
        assert resp.status == 429 and resp.getheader("Retry-After") == "1", resp.status
        assert "message" in json.loads(resp.read())
    finally:
        resp.close()
        conn.close()
    ping()
    conn, resp = streams.pop()
    resp.close()
    conn.close()
    for _ in range(20):
        conn, resp = event_stream()
        if resp.status == 200:
            streams.append((conn, resp))
            break
        resp.close()
        conn.close()
        time.sleep(0.5)
    else:
        raise AssertionError("closed event stream did not return its capacity")
    ping()
    print("PASS event stream saturation rejects overflow, preserves control API and releases slots")
finally:
    for conn, resp in streams:
        resp.close()
        conn.close()
