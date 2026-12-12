import argparse
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import os

from server.reactor import Reactor

if __name__ == "__main__":
    try:
        parser = argparse.ArgumentParser()
        parser.add_argument("--port", type = int, default = 9000)
        parser.add_argument("--host", type = str, default = "127.0.0.1")
        parser.add_argument("--procs", type = int, default = os.cpu_count() or 4)
        parser.add_argument("--threads", type = int, default = 12)
        args = parser.parse_args()


        pp = ProcessPoolExecutor(max_workers=args.procs)
        list(pp.map(abs, range(args.procs)))

        tp = ThreadPoolExecutor(max_workers=args.threads)
        Reactor(args.host, args.port, tp, pp).run()
        
    finally:
        tp.shutdown(wait=False, cancel_futures=True)
        pp.shutdown(wait=False, cancel_futures=True)



