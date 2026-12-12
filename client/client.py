import argparse
import json
import socket
import struct
import sys
import time

from benchmarks.run_benchmark import generate_data
from protocol.framing import MAX_MESSAGE_BYTES, ProtocolError, encode_frame, recv_exact


def send_request(host, port, obj, timeout) -> dict:
    with socket.create_connection((host, port), timeout=timeout) as s:
        s.sendall(encode_frame(obj))
        header = recv_exact(s, 4)
        n = struct.unpack("!I", header)[0]
        if n > MAX_MESSAGE_BYTES:
            raise ProtocolError("The message is too big")
        body = recv_exact(s, n)
        return json.loads(body)
    
def send_with_retry(host, port, obj, timeout, retries) -> dict:
    for attempt in range(retries + 1):
        try:
            return send_request(host, port, obj, timeout)
        except (socket.timeout, ConnectionError):
            if attempt == retries:
                raise
            delay = 2 ** attempt
            print(f"attempt {attempt + 1} failed, retry in {delay} s")
            time.sleep(delay)    

def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--port", type = int, default = 9000)
    parser.add_argument("--host", type = str, default = "127.0.0.1")
    parser.add_argument("--size", type = int, default = 100000)
    parser.add_argument("--workers", type = int, default = 4)
    parser.add_argument("--seed", type = int, default = 42)
    parser.add_argument("--timeout", type = float, default = 30)
    parser.add_argument("--retries", type = int, default = 3)
    parser.add_argument("--verify", action="store_true")

    args = parser.parse_args()

    data = generate_data(args.size, args.seed)
    req = {"type": "sort", "array": data, "workers": args.workers}
    start = time.perf_counter()
    try:
        resp = send_with_retry(args.host, args.port, req, args.timeout, args.retries)
    except (socket.timeout, ConnectionError, ProtocolError, ValueError) as e:
        print(f"failed after {args.retries + 1} attempts: {e}")
        sys.exit(1)
    elapsed = time.perf_counter() - start

    if resp["status"] == "error":
        print(f"error: {resp.get('message')}")
        sys.exit(1)

    print(f"status: ok")
    print(f"round trip: {elapsed:.3f} s")
    print(f"server time: {resp['server_time']:.3f} s")

    if args.verify:
        if resp["sorted"] == sorted(data):
            print("verify: OK")
        else:
            print("verify: FAIL")
            sys.exit(1)

if __name__ == "__main__":
    main()    

