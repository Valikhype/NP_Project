import random
import unittest
from concurrent.futures import ProcessPoolExecutor

from algorithms.merge_sort import merge, merge_sort
from algorithms.sort_parallel import sort_parallel

class TestMergeSort(unittest.TestCase):
    def test_merge(self):
        self.assertEqual(merge([1, 3, 5], [2, 4]), [1, 2, 3, 4, 5])
        self.assertEqual(merge([], [1]), [1])

    def test_edge_cases(self):
        self.assertEqual(merge_sort([]), [])
        self.assertEqual(merge_sort([5]), [5])
        self.assertEqual(merge_sort([2, 2, 1, 1]), [1, 1, 2, 2])
        self.assertEqual(merge_sort([3, -1, 2.5, 0]), [-1, 0, 2.5, 3])

    def test_random_vs_sorted(self):
        rng = random.Random(42)
        for _ in range(200):
            a = [rng.randint(-1000, 1000) for _ in range(rng.randint(0, 300))]
            self.assertEqual(merge_sort(a), sorted(a))

    def test_does_not_mutate_input(self):
        a = [3, 1, 2]
        merge_sort(a)
        self.assertEqual(a, [3, 1, 2])



class TestSortParallel(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.executor = ProcessPoolExecutor(max_workers=5)

    @classmethod
    def tearDownClass(cls):
        cls.executor.shutdown()

    def test_equals_sorted(self):
        rng = random.Random(1)
        for n in (0, 5, 10_001, 20_003):
            a = [rng.randint(-1000, 1000) for _ in range(n)]
            for w in (1, 2, 3, 4, 5):
                self.assertEqual(sort_parallel(a, w, self.executor), sorted(a))

if __name__ == "__main__":
    unittest.main()