import json
import struct


MAX_MESSAGE_BYTES = 64 * 1024 * 1024

class ProtocolError(Exception):
    pass 

def encode_frame(obj: object) -> bytes:
    body = json.dumps(obj, allow_nan=False).encode("utf-8")
    n = len(body)
    header = struct.pack("!I", n)
    return header + body

def recv_exact(sock, n) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("connection closed")
        buf += chunk
    return bytes(buf)

class FrameDecoder:
    def __init__(self):
        self._buf = bytearray()

    def feed(self, data: bytes) -> list[bytes]:
        self._buf += data
        messages = []
        while True:
            if len(self._buf) < 4:
                break
            n = struct.unpack("!I", self._buf[:4])[0]
            if n > MAX_MESSAGE_BYTES:
                raise ProtocolError("The message is too big")
            if len(self._buf) < 4 + n:
                break
            messages.append(bytes(self._buf[4:4+n]))
            del self._buf[:4+n]
        return messages
    def has_partial(self) -> bool:
        return len(self._buf) > 0
    
   
        

