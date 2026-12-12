import csv
import os
import random
import statistics
import time
from concurrent.futures import ProcessPoolExecutor
from typing import Callable

from algorithms.merge_sort import merge_sort
from algorithms.sort_parallel import sort_parallel

SIZES = [100_000, 1_000_000, 3_000_000]
PROCS = [1, 2, 4, 8]
FIELDS = ["size", "p", "t1", "t1_stdev", "tp", "tp_stdev", "speedup", "alpha"]


def generate_data(size: int, seed: int = 42) -> list[int]:
    rng = random.Random(seed)
    return [rng.randint(-10**9, 10**9) for _ in range(size)]


def measure(func: Callable, data: list[int], runs: int = 5) -> tuple[float, float]:
    func(data)                                  
    times = []
    for _ in range(runs):
        start = time.perf_counter()
        func(data)
        times.append(time.perf_counter() - start)
    return statistics.mean(times), statistics.stdev(times)


def run(path: str = "results/benchmark.csv") -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    print(f"cpu_count={os.cpu_count()}")

    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()

        for size in SIZES:
            data = generate_data(size)
            t1, t1_sd = measure(merge_sort, data)
            print(f"size={size} T1={t1:.3f}s (±{t1_sd:.3f})")

            for p in PROCS:
                with ProcessPoolExecutor(max_workers=p) as ex:
                    list(ex.map(abs, range(p)))            
                    tp, tp_sd = measure(lambda d: sort_parallel(d, p, ex), data)

                speedup = t1 / tp
                alpha = (1 - 1 / speedup) / (1 - 1 / p) if p > 1 else None

                w.writerow({
                    "size": size, "p": p,
                    "t1": t1, "t1_stdev": t1_sd,
                    "tp": tp, "tp_stdev": tp_sd,
                    "speedup": speedup, "alpha": alpha,
                })
                f.flush()                                  
                print(f"  p={p} Tp={tp:.3f}s (±{tp_sd:.3f}) S={speedup:.2f}")


if __name__ == "__main__":
    run()