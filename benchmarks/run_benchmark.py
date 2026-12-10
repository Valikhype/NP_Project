import random
import statistics
import time
from typing import Callable
import csv
import os
from concurrent.futures import ProcessPoolExecutor

from algorithms.merge_sort import merge_sort
from algorithms.sort_parallel import sort_parallel

SIZES = [100_000]
PROCS = [1, 2, 4, 8, 12, 16]

def generate_data(size: int, seed: int = 42) -> list[int]:
    rng = random.Random(seed)
    return [rng.randint(-10**9,10**9) for _ in range(size)]

def measure(func: Callable, data: list[int], runs: int = 5) -> tuple[float, float]:
    func(data)
    times = []
    for i in range(runs):
        start = time.perf_counter()
        func(data)
        times.append(time.perf_counter() - start)

    return statistics.mean(times), statistics.stdev(times)

def run() -> list[dict]:
    rows = []
    for size in SIZES:
        data = generate_data(size)            


        t1, _ = measure(merge_sort, data)
        print(f"size={size} T1={t1:.3f}s")

        for p in PROCS:
            with ProcessPoolExecutor(max_workers=p) as ex:
                list(ex.map(abs, range(p)))     
                tp, tp_sd = measure(lambda d: sort_parallel(d, p, ex), data)

            speedup = t1 / tp
   
            alpha = (1 - 1 / speedup) / (1 - 1 / p) if p > 1 else None

            rows.append({
                "size": size, "p": p,
                "mean": tp, "stdev": tp_sd,
                "speedup": speedup,
                "alpha": alpha,
            })
            print(f"  Process count={p} Time par={tp:.3f} Time seq={t1:.3f} Speedup={speedup:.2f}")
    return rows


def save_csv(rows, dir="results"):
    os.makedirs(dir, exist_ok=True)
    with open(dir + "/benchmark.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames = rows[0].keys())
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    save_csv(run())