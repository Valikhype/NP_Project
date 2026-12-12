import json
import random
import socket
import struct
import threading
import time
import unittest
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from unittest import mock

from protocol.framing import encode_frame, recv_exact
from server import reactor as reactor_mod
from server.reactor import Reactor


def read_response(sock):
    n = struct.unpack("!I", recv_exact(sock, 4))[0]
    return json.loads(recv_exact(sock, n))


def request(sock, obj):
    sock.sendall(encode_frame(obj))
    return read_response(sock)


class TestServer(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.pp = ProcessPoolExecutor(2)
        list(cls.pp.map(abs, range(2)))     
        cls.tp = ThreadPoolExecutor(8)

    @classmethod
    def tearDownClass(cls):
        cls.tp.shutdown()
        cls.pp.shutdown()

    def setUp(self):
        self.reactor = Reactor("127.0.0.1", 0, self.tp, self.pp)
        self.thread = threading.Thread(target=self.reactor.run, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.reactor.stop()
        self.thread.join(5)

    def connect(self):
        s = socket.create_connection(self.reactor.address, timeout=10)
        self.addCleanup(s.close)
        return s

    def test_normal_request(self):
        resp = request(self.connect(), {"type": "sort", "array": [3, 1, 2], "workers": 2})
        self.assertEqual(resp["status"], "ok")
        self.assertEqual(resp["sorted"], [1, 2, 3])

    def test_parallel_branch(self):
        data = [random.randint(-10**9, 10**9) for _ in range(20_003)]
        resp = request(self.connect(), {"type": "sort", "array": data, "workers": 4})
        self.assertEqual(resp["sorted"], sorted(data))

    def test_concurrent_clients(self):
        results = []

        def worker(seed):
            rng = random.Random(seed)
            data = [rng.randint(-100, 100) for _ in range(500)]
            with socket.create_connection(self.reactor.address, timeout=10) as s:
                resp = request(s, {"type": "sort", "array": data, "workers": 2})
            results.append(resp["status"] == "ok" and resp["sorted"] == sorted(data))

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(results, [True] * 10)

    def test_chunked_send(self):
        s = self.connect()
        frame = encode_frame({"type": "sort", "array": [3, 1, 2], "workers": 1})
        for i in range(0, len(frame), 5):
            s.sendall(frame[i:i + 5])
            time.sleep(0.05)
        self.assertEqual(read_response(s)["sorted"], [1, 2, 3])

    def test_bad_requests_keep_connection(self):
        s = self.connect()
        self.assertEqual(request(s, {"type": "hack", "array": [1], "workers": 1})["status"], "error")
        self.assertEqual(request(s, {"type": "sort", "array": "x", "workers": 1})["status"], "error")
        s.sendall(struct.pack("!I", 5) + b"{oops")             
        self.assertEqual(read_response(s)["status"], "error")
        self.assertEqual(request(s, {"type": "sort", "array": [2, 1], "workers": 1})["sorted"], [1, 2])

    def test_oversized_length_closes(self):
        s = self.connect()
        s.sendall(b"\xff\xff\xff\xff")
        self.assertEqual(read_response(s)["status"], "error")
        self.assertEqual(s.recv(1), b"")                       

    def test_idle_timeout(self):
        with mock.patch.object(reactor_mod, "IDLE_TIMEOUT", 1):
            s = self.connect()
            s.settimeout(5)
            self.assertEqual(s.recv(1), b"")

    def test_client_leaves_before_response(self):
        data = [random.randint(-10**9, 10**9) for _ in range(30_000)]
        s = self.connect()
        s.sendall(encode_frame({"type": "sort", "array": data, "workers": 2}))
        s.close()
        time.sleep(1)                                       
        resp = request(self.connect(), {"type": "sort", "array": [2, 1], "workers": 1})
        self.assertEqual(resp["sorted"], [1, 2])              

    def test_connection_limit(self):
        with mock.patch.object(reactor_mod, "MAX_CONNECTIONS", 2):
            self.connect()
            self.connect()
            c = self.connect()
            c.settimeout(5)
            self.assertEqual(c.recv(1), b"")                 


if __name__ == "__main__":
    unittest.main()