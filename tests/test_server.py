import socket, struct
import json
import time
from protocol.framing import encode_frame, recv_exact
from benchmarks.run_benchmark import generate_data

data1 = generate_data(2000000)



s = socket.create_connection(("127.0.0.1", 9000))
s.sendall(b"\x00\x00\x10\x00")
try:
    for _ in range(20):
        s.sendall(b"\x00")
        time.sleep(2)
    print("FAIL")
except (BrokenPipeError, ConnectionResetError):
    print("OK: READ_TIMEOUT")

s = socket.create_connection(("127.0.0.1", 9000))
s.settimeout(10)                 
try:
    data = s.recv(1)             
    print("OK: IDLE_TIMEOUT" if data == b"" else "FAIL: received data")
except socket.timeout:
    print("FAIL: server did not close in 10 seconds")
except ConnectionResetError:
    print("OK: IDLE_TIMEOUT")

#n = struct.unpack("!I", recv_exact(s, 4))[0]
#resp = json.loads(recv_exact(s, n))
#print(resp["status"], resp.get("message"), resp.get("server_time"))