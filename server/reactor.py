
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures import ThreadPoolExecutor
from enum import Enum, auto
import selectors
import socket
import time
import traceback
import queue

from algorithms.sort_parallel import sort_parallel
from protocol.validation import ValidationError, parse_request
from protocol.framing import FrameDecoder, ProtocolError, encode_frame


IDLE_TIMEOUT = 30
READ_TIMEOUT = 60


def handle_request(body: bytes, process_pool: ProcessPoolExecutor) -> bytes:
    start = time.perf_counter()
    try:
        req = parse_request(body)
        result = sort_parallel(req.array, req.workers, process_pool)
        return encode_frame({"status": "ok", "sorted": result, "server_time": time.perf_counter() - start })
    except ValidationError as e:
        return encode_frame({"status": "error", "message": str(e)})
    except Exception:
        traceback.print_exc()
        return encode_frame({"status": "error", "message": "internal error"})





MAX_CONNECTIONS = 100

class ConnectionState(Enum):
    READING = auto()
    BUSY = auto()
    WRITING = auto()


class Connection:
    def __init__(self, sock: socket.socket, addr: tuple[str, int]) -> None:
        self.sock = sock
        self.addr = addr
        self.decoder: FrameDecoder = FrameDecoder()
        self.out_buf: bytearray = bytearray()
        self.state: ConnectionState = ConnectionState.READING
        self.last_activity: float = time.monotonic()
        self.msg_started: float | None = None
        self.close_after_write = False

class Reactor:     
    def __init__(self, host: str, port: int, thread_pool: ThreadPoolExecutor, process_pool: ProcessPoolExecutor) -> None:
        self.srv: socket.socket = socket.socket()  
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind((host, port))
        self.srv.listen()
        self.srv.setblocking(False)
        self.sel = selectors.DefaultSelector()
        self.sel.register(self.srv, selectors.EVENT_READ, data=self._accept)
        self.connections: dict[socket.socket, Connection] = {}
        self.thread_pool = thread_pool
        self.process_pool = process_pool
        self.results: queue.SimpleQueue[tuple[Connection, bytes]] = queue.SimpleQueue()
        self.wake_r, self.wake_w = socket.socketpair()
        self.wake_r.setblocking(False)
        self.wake_w.setblocking(False)
        self.sel.register(self.wake_r, selectors.EVENT_READ, data=self._on_wakeup)
        self.address = self.srv.getsockname()
        self._running = True

    def _on_wakeup(self, sock: socket.socket, events: int):
        try:
            self.wake_r.recv(4096)
        except BlockingIOError:
            pass
        while True:
            try:
                conn, response = self.results.get_nowait()
            except queue.Empty:
                break
            if conn.sock not in self.connections:
                continue
            self._queue_response(conn, response)        
        

    def _work(self, conn: Connection, body: bytes) -> None:
        response = handle_request(body, self.process_pool)
        self.results.put((conn, response))
        try:
            self.wake_w.send(b"x")
        except BlockingIOError:
            pass

    def _check_timeouts(self):
        now = time.monotonic()
        for conn in list(self.connections.values()): 
            if conn.state != ConnectionState.BUSY:
                if conn.msg_started is not None and now - conn.msg_started > READ_TIMEOUT:
                    self._close(conn)
                    
                elif now - conn.last_activity > IDLE_TIMEOUT:
                    self._close(conn)
                 

    def _accept(self, sock: socket.socket, events: int):
        try:
            client_sock, addr = self.srv.accept()
        except BlockingIOError:
            return 
        if len(self.connections) >= MAX_CONNECTIONS:
            client_sock.close()
            return 
        client_sock.setblocking(False)
        conn = Connection(client_sock, addr)
        self.connections[client_sock] = conn
        self.sel.register(client_sock, selectors.EVENT_READ, data=self._on_event)   

    def _on_event(self, sock: socket.socket, events: int):
        conn = self.connections[sock]
        if events & selectors.EVENT_READ:
            self._on_readable(conn)
        if sock not in self.connections:
            return
        if events & selectors.EVENT_WRITE:
            self._on_writable(conn)

    def _on_readable(self, conn: Connection):
        try:
            data: bytes = conn.sock.recv(65536)
        except BlockingIOError:
            return    
        except ConnectionError:
            self._close(conn)
            return
        if not data:
            self._close(conn)
            return

        conn.last_activity = time.monotonic()

        try:
            messages: list[bytes] = conn.decoder.feed(data)
        except ProtocolError as e:
            self._queue_response(conn, encode_frame({"status": "error", "message": str(e)}), close_after=True)
            return
        if len(messages) > 1:
            self._queue_response(conn, encode_frame({"status": "error", "message": "one request at a time"}), close_after=True)     
            return 
        if conn.decoder.has_partial():
            if conn.msg_started is None:
                conn.msg_started = time.monotonic()
        else:
            conn.msg_started = None 
        if not messages:
            return
       
        conn.state = ConnectionState.BUSY
        self.sel.unregister(conn.sock)
        self.thread_pool.submit(self._work, conn, messages[0])
            
            



    def _on_writable(self, conn: Connection):
        try:
            sent = conn.sock.send(conn.out_buf)
        except BlockingIOError:
            return    
        except ConnectionError:
            self._close(conn)
            return
        conn.last_activity = time.monotonic()
        del conn.out_buf[:sent]

        if not conn.out_buf and conn.close_after_write:
            self._close(conn)
            return
        elif not conn.out_buf:
            conn.state = ConnectionState.READING
            self.sel.modify(conn.sock, selectors.EVENT_READ, data = self._on_event)

        
        

    def _close(self, conn: Connection):
        try:
            self.sel.unregister(conn.sock)
        except (KeyError, ValueError):
            pass
        conn.sock.close()
        self.connections.pop(conn.sock, None)

    def close(self):
        for conn in list(self.connections.values()):
            self._close(conn)
        self.sel.unregister(self.srv)
        self.srv.close()
        self.wake_r.close()
        self.wake_w.close()
        self.sel.close()    

    def _queue_response(self, conn: Connection, data: bytes, close_after = False):
        conn.out_buf += data
        if conn.state == ConnectionState.BUSY:
            self.sel.register(conn.sock, selectors.EVENT_WRITE, data=self._on_event)
        else:
            self.sel.modify(conn.sock, selectors.EVENT_WRITE, data = self._on_event)
        conn.state = ConnectionState.WRITING
        conn.close_after_write = close_after

    

    def run(self):
        try:
            while self._running:
                for key, events in self.sel.select(timeout=1.0):
                    key.data(key.fileobj, events)
                self._check_timeouts()    
        except KeyboardInterrupt:
            pass
        finally:
            self.close()
    def stop(self):
        self._running = False
        try:
            self.wake_w.send(b"x")
        except OSError:
            pass            
           



    






