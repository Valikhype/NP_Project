# Parallel Merge Sort over TCP

Network Programming course project, Faculty of Mathematics and Informatics, Sofia University "St. Kliment Ohridski", winter semester 2026/2027.

Author: `Valentyn Stoianov`, faculty number `3MI8000078`

A client sends an array of numbers to a server over TCP. The server sorts it with a parallel merge sort and sends the result back. The server is built around the Reactor pattern: one thread watches all sockets with a selector, a thread pool handles requests, and a process pool does the actual sorting.

## Contents

1. [Project structure](#1-project-structure)
2. [Architecture](#2-architecture)
3. [Algorithm](#3-algorithm)
4. [Performance results](#4-performance-results)
5. [Security and reliability](#5-security-and-reliability)
6. [Build, run and test](#6-build-run-and-test)
7. [Known limitations](#7-known-limitations)

## 1. Project structure

```
project/
├── algorithms/
│   ├── merge_sort.py        sequential merge sort
│   └── sort_parallel.py     parallel merge sort (process pool + merge tree)
├── protocol/
│   ├── framing.py           length-prefixed framing, FrameDecoder, recv_exact
│   └── validation.py        strict request validation
├── server/
│   ├── reactor.py           selector-based reactor, request handler
│   └── main.py              command-line entry point, creates the pools
├── client/
│   └── client.py            command-line client with timeout, retry, verify
├── benchmarks/
│   └── run_benchmark.py     speedup measurements, writes results/benchmark.csv
├── results/                 benchmark output
├── tests/                   unit and integration tests
├── README.md
└── requirements.txt
```

## 2. Architecture

### 2.1 Components

```
 client ──TCP──▶  Reactor thread  ──submit──▶  Thread pool  ──map──▶  Process pool
                  (selector, all                (handle_request:       (merge_sort on
                   socket I/O)                   parse, wait,           chunks, CPU-bound)
                       ▲                         build response)
                       │                              │
                       └── result queue + wake-up ────┘
                           socket pair (self-pipe)
```

| Component | Runs in | Responsibility |
|---|---|---|
| Reactor | one dedicated thread | accept, `recv`, `send`, framing, timeouts, selector registration |
| Thread pool | worker threads | `handle_request`: parse and validate JSON, call `sort_parallel`, wait for the result, encode the response |
| Process pool | worker processes | sort chunks with `merge_sort`. Processes are used because of the GIL: threads give no real parallelism for CPU-bound Python code |

The thread pool exists so the reactor never blocks. `handle_request` blocks while it waits for the processes, and `json.loads` on a large array takes noticeable time, so neither may run in the reactor thread.

### 2.2 Wire protocol

Every message, in both directions, is one frame:

```
[ 4 bytes: body length, unsigned, big-endian ][ body: UTF-8 JSON ]
```

TCP is a byte stream without message boundaries, so the length prefix is what lets the receiver know where one message ends. The length is checked against `MAX_MESSAGE_BYTES` (64 MiB) before the body is read.

Request:

```json
{"type": "sort", "array": [3, 1, 2], "workers": 4}
```

Successful response:

```json
{"status": "ok", "sorted": [1, 2, 3], "server_time": 0.123}
```

Error response:

```json
{"status": "error", "message": "workers out of range"}
```

`workers` is the number of chunks the array is split into. The real parallelism ceiling is set by the server option `--procs` (the size of the process pool).

### 2.3 Connection life cycle

Each client connection is a `Connection` object owned by the reactor, with one of three states:

```
READING ──(complete frame)──▶ BUSY ──(response ready)──▶ WRITING ──(buffer empty)──▶ READING
```

- **READING**: the socket is registered for reads. `recv` data goes into `FrameDecoder`, which accumulates bytes and returns every complete frame.
- **BUSY**: the request was handed to the thread pool and the socket is unregistered from the selector. The connection allows one request at a time.
- **WRITING**: the response is in `out_buf` and the socket is registered for writes. `send` may write only part of the buffer, so the socket stays registered until the buffer is empty.

### 2.4 Returning results to the reactor (self-pipe)

Pool threads never touch sockets or the selector. When `handle_request` finishes, the worker thread:

1. puts `(connection, response_bytes)` into a `queue.SimpleQueue`;
2. writes one byte into a `socketpair`.

The read end of the socket pair is registered in the selector, so the byte wakes the reactor out of `select()`. The reactor drains the queue, puts each response into the connection's `out_buf` and registers the socket for writing. All socket and selector operations therefore stay in one thread and need no locks.

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Reactor thread
    participant T as Thread pool
    participant P as Process pool

    C->>R: frame (length + JSON)
    R->>R: FrameDecoder.feed, state = BUSY, unregister socket
    R->>T: submit(_work, conn, body)
    T->>T: parse_request (validation)
    T->>P: map(merge_sort, chunks)
    P-->>T: sorted chunks
    T->>T: merge tree, encode response
    T->>R: queue.put((conn, response)) + wake-up byte
    R->>R: drain queue, state = WRITING, register for write
    R->>C: response frame
    R->>R: buffer empty, state = READING
```

### 2.5 Error handling policy

| Situation | Detected by | Reaction |
|---|---|---|
| Frame length above the limit | `FrameDecoder` (`ProtocolError`) | error response, then close the connection |
| More than one frame received while a request is pending | reactor | error response, then close |
| Invalid JSON, wrong types, values out of range | `parse_request` (`ValidationError`) | error response, connection stays open |
| Unexpected exception in a worker | `handle_request` | traceback printed on the server, client gets `"internal error"` |
| Client disconnects while its request is running | `send` raises `ConnectionError` | connection is closed, the finished response is dropped |

## 3. Algorithm

### 3.1 Sequential merge sort

`merge(left, right)` walks two sorted lists with two indices (no `pop(0)`, which is O(n)) and is stable. `merge_sort` splits the list in half, sorts each half recursively and merges them.

- Time: O(n log n) in all cases.
- Memory: O(n) for the merged lists, recursion depth O(log n).

### 3.2 Parallel merge sort

`sort_parallel(data, workers, executor)`:

1. If `workers == 1` or `len(data) < 10 000`, call the sequential version. For small inputs the cost of sending data to other processes is larger than the gain.
2. Split `data` into `workers` chunks of size `ceil(n / workers)`.
3. `executor.map(merge_sort, chunks)` sorts the chunks in parallel in separate processes.
4. Merge the sorted chunks pairwise in the main process. A pairwise merge tree needs ceil(log2 p) rounds, and every round processes n elements in total.

The executor is passed in from outside; `sort_parallel` never creates or closes a pool.

Complexity: the parallel part is O((n / p) log(n / p)) per process. The sequential part is the split, pickling the data to the processes and back, and the final merge tree, which is O(n log p).

### 3.3 What limits the speedup

By Amdahl's law the speedup is `S(p) = 1 / ((1 - α) + α / p)`, where α is the parallelizable fraction. In this program the sequential part is:

- slicing the array into chunks;
- pickling chunks into the worker processes and the sorted chunks back (inter-process copies);
- the final merge tree, which runs in the main process in pure Python and grows with log p.

The last item matters most: the more chunks there are, the more merge rounds run sequentially, so the sequential share of the work is not constant (see the next section).

## 4. Performance results

### 4.1 Setup

| | |
|---|---|
| CPU | AMD Ryzen 5 3600, 6 cores, 12 threads (2 threads per core) |
| OS | Linux, x86_64 |
| Python | 3.14 |
| Data | random integers in [-10^9, 10^9], fixed seed 42, generated once per size |
| Method | pool created and warmed up before timing, then 1 discarded warm-up run and 5 timed runs (`time.perf_counter`); mean and standard deviation reported |
| T1 | time of the plain sequential `merge_sort` without any pool |
| Speedup | `S = T1 / Tp` |
| α | `α = (1 - 1/S) / (1 - 1/p)`, solved from Amdahl's law for each measurement |

The benchmark measures `sort_parallel` directly, without the network layer. Raw numbers are in `results/benchmark.csv`.

For `p = 1`, `sort_parallel` takes the sequential branch, so S is about 1 there by construction.

### 4.2 Results

n = 100 000, T1 = 0.180 s (± 0.009)

| p | Tp (s) | σ (s) | Speedup | α |
|---|---|---|---|---|
| 1 | 0.174 | 0.003 | 1.03 | n/a |
| 2 | 0.096 | 0.002 | 1.88 | 0.94 |
| 4 | 0.063 | 0.004 | 2.88 | 0.87 |
| 8 | 0.063 | 0.004 | 2.87 | 0.75 |
| 12 | 0.056 | 0.002 | 3.22 | 0.75 |
| 16 | 0.061 | 0.001 | 2.94 | 0.70 |

n = 1 000 000, T1 = 2.092 s (± 0.038)

| p | Tp (s) | σ (s) | Speedup | α |
|---|---|---|---|---|
| 1 | 2.131 | 0.083 | 0.98 | n/a |
| 2 | 1.208 | 0.061 | 1.73 | 0.84 |
| 4 | 0.745 | 0.009 | 2.81 | 0.86 |
| 8 | 0.656 | 0.016 | 3.19 | 0.79 |
| 12 | 0.619 | 0.019 | 3.38 | 0.77 |
| 16 | 0.650 | 0.017 | 3.22 | 0.74 |

n = 5 000 000, T1 = 12.135 s (± 0.025)

| p | Tp (s) | σ (s) | Speedup | α |
|---|---|---|---|---|
| 1 | 12.146 | 0.124 | 1.00 | n/a |
| 2 | 6.790 | 0.050 | 1.79 | 0.88 |
| 4 | 4.128 | 0.039 | 2.94 | 0.88 |
| 8 | 3.516 | 0.045 | 3.45 | 0.81 |
| 12 | 3.378 | 0.047 | 3.59 | 0.79 |
| 16 | 3.427 | 0.035 | 3.54 | 0.77 |

α values here are computed from the rounded numbers in the tables; `results/benchmark.csv` has the exact values.

### 4.3 Analysis

- **Speedup grows up to p = 8 to 12 and then flattens at about 3.4 to 3.6** for the larger inputs. The best result is 3.59 (n = 5 000 000, p = 12).
- **p = 16 is no better than p = 12.** The CPU has 12 hardware threads, so beyond 12 processes compete for the same threads and extra processes only add overhead.
- **The CPU has 6 physical cores.** Two hardware threads on one core share its execution units, so going from 6 to 12 processes does not double the compute capacity. This is one reason the speedup stays well below p.
- **α is not constant.** Amdahl's law assumes a fixed parallel fraction, but here α falls as p grows (for n = 5 000 000 from 0.88 at p = 2 and 4 to 0.77 at p = 16). The sequential part grows with p: more chunks mean more rounds in the merge tree and more data copied between processes. With a constant α = 0.88, Amdahl's law would predict a speedup of about 5.2 at p = 12; the measured 3.59 is lower.
- **Small inputs scale worse.** For n = 100 000 the useful work is only 0.18 s, so the fixed costs (pickling, process communication, merging) take a larger share. The speedup stops at about 3.2.
- **Measurements are stable.** Standard deviations are small compared with the means (mostly below 5%), so the trends are not noise.

## 5. Security and reliability

Mapped to section 5 of the assignment.

**5.1 Input validation**

- *Buffer overflow / memory exhaustion:* the frame length is checked against `MAX_MESSAGE_BYTES` (64 MiB) before any body bytes are read; the array is limited to `MAX_ELEMENTS` (5 000 000); the number of open connections is limited to 100.
- *Injection:* the body is parsed only with `json.loads`, never `eval`; the body is decoded strictly as UTF-8; the root must be an object with exactly the fields `type`, `array`, `workers`; unknown or missing fields are rejected; `type` must equal `"sort"`.
- *Value checks:* array elements must be `int` or `float`; `bool` is rejected explicitly (it is a subclass of `int`); `NaN` and `Infinity` are rejected both at parse time and with `math.isfinite` (this also catches `1e999`); `workers` must be an integer from 1 to 32.
- *Hostile structure:* deeply nested JSON raises `RecursionError`, which is converted into a validation error.

**5.2 Exception handling, timeouts and retries**

- Server: idle connections are closed after 30 s (`IDLE_TIMEOUT`); a connection that holds an incomplete message for more than 60 s is closed (`READ_TIMEOUT`, protection against slow-loris clients). The time a request spends in the thread pool is not counted against the connection.
- `handle_request` converts every exception into an error response, so a worker never fails silently and the client never waits forever for a lost result.
- Client: every socket operation has a timeout (`--timeout`). On `socket.timeout` and `ConnectionError` the client retries with exponential backoff (1, 2, 4 seconds; `--retries` sets the number of retries). Sorting is idempotent, so retrying is safe. `status: error` responses and protocol errors are not retried because the same request would fail again.

**5.3 Synchronization and race conditions**

Race conditions are avoided by design instead of with locks: the selector, all sockets and all `Connection` objects are used only by the reactor thread. Worker threads receive a request body, return bytes and talk to the reactor only through a `queue.SimpleQueue` and a socket pair. The program has no shared mutable state that needs a mutex.

**5.4 Minimal shared state**

The only structures that cross a thread boundary are the result queue and the wake-up socket pair. Worker threads do not read or modify connection state.

**5.5 Thread-safe data structures**

`queue.SimpleQueue` for results, and `ThreadPoolExecutor` and `ProcessPoolExecutor` for work distribution.

## 6. Build, run and test

Requirements: Python 3.10 or newer (developed and tested with 3.14). Only the standard library is used, so there is nothing to install (`requirements.txt` lists no packages).

Run every command from the project root.

**Start the server**

```
python -m server.main --host 127.0.0.1 --port 9000 --procs 4 --threads 8
```

`--procs` is the size of the process pool (default: number of CPUs), `--threads` is the size of the thread pool (default 4, which also limits how many requests are processed at the same time). Stop the server with Ctrl+C.

**Run the client**

```
python -m client.client --size 1000000 --workers 4 --verify
```

Options: `--host`, `--port`, `--size`, `--workers`, `--seed`, `--timeout`, `--retries`, `--verify`. The client prints the status, the round-trip time and the server-side time; with `--verify` it also compares the result with Python's `sorted()`.

**Run the tests**

```
python -m unittest discover tests
```

- `test_protocol.py`: framing (byte-by-byte delivery, several frames in one chunk, oversized length) and validation (malformed JSON, wrong types, `NaN`, `1e999`, empty array, bad `workers`, extra fields, deep nesting).
- `test_mergesort.py`: sequential and parallel sort against `sorted()`.
- `test_server.py`: integration tests against a live server on a free port (normal and large requests, 10 concurrent clients, chunked sending, bad requests that keep the connection alive, oversized length, idle timeout, client leaving before the response, connection limit).

**Run the benchmark**

```
python -m benchmarks.run_benchmark
```

It writes `results/benchmark.csv` row by row (columns: `size, p, t1, t1_stdev, tp, tp_stdev, speedup, alpha`). The full run takes a long time (the largest input is 5 000 000 elements); close other heavy programs before running it.

## 7. Known limitations

- There is no timeout on the sort itself: a very long sort keeps one pool thread busy until it finishes, and worker processes cannot be cancelled once started.
- The network layer was not benchmarked. The reported speedups cover the sorting algorithm only; JSON encoding and network transfer add time on top of `server_time`.
- The final merge runs sequentially in pure Python in the main process, which is the main reason the speedup stays near 3.5.
- One request at a time per connection; a second request sent before the first response is treated as a protocol violation.
- Responses that are ready when the server shuts down are dropped.
- Very large arrays near `MAX_ELEMENTS` can exceed the 64 MiB frame limit, depending on the size of the numbers.
