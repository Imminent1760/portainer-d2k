import socket
import threading
import unittest

from api_relay import Relay


class RelayTests(unittest.TestCase):
    def test_half_close_and_reset_do_not_end_listener(self):
        with socket.socket() as backend, Relay(0, "127.0.0.1", None) as relay:
            backend.bind(("127.0.0.1", 0))
            backend.listen()
            backend.settimeout(5)
            relay.target = backend.getsockname()
            thread = threading.Thread(target=relay.serve_forever, daemon=True)
            thread.start()
            try:
                # An abandoned upstream connection cannot stop the listener.
                with socket.create_connection(relay.server_address, timeout=5):
                    with backend.accept()[0]:
                        pass
                for payload in (b"first\x00\xff", b"second" * 8192):
                    with socket.create_connection(relay.server_address, timeout=5) as client:
                        with backend.accept()[0] as upstream:
                            upstream.settimeout(5)
                            client.sendall(payload)
                            client.shutdown(socket.SHUT_WR)
                            with upstream.makefile("rb") as received:
                                self.assertEqual(received.read(), payload)
                            upstream.sendall(payload[::-1])
                            upstream.shutdown(socket.SHUT_WR)
                            with client.makefile("rb") as received:
                                self.assertEqual(received.read(), payload[::-1])
            finally:
                relay.shutdown()
                thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
