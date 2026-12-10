from concurrent.futures import ProcessPoolExecutor
from math import ceil
from algorithms.merge_sort import merge_sort, merge

THRESHOLD = 10_000

def merge_list(parts: list[list]) -> list:
    while len(parts) > 1:
        merged = []
        for i in range(0, len(parts) - 1, 2):
            merged.append(merge(parts[i], parts[i + 1]))
        if len(parts) % 2 == 1:
            merged.append(parts[-1])
        parts = merged
        
    return parts[0]   

def sort_parallel(data: list, workers: int, executor: ProcessPoolExecutor) -> list:
    original_size = len(data)

    if workers == 1 or original_size < THRESHOLD:
        return merge_sort(data)    
    
    size = ceil(original_size/workers)
    chunks = []
    for i in range(workers):
        chunks.append(data[i * size : (i+1) * size])      
    results = list(executor.map(merge_sort, chunks))

    return merge_list(results)

    





