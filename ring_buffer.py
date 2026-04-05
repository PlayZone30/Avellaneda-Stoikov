"""
Pure Python port of Hummingbot's ring_buffer.pyx (Cython circular buffer).
All Cython syntax (cdef, cimport, cinit) stripped — behavior identical.
"""

import numpy as np


class RingBuffer:
    """
    Fixed-size circular buffer backed by a NumPy float64 array.
    Maintains insertion order when converting to numpy array.
    """

    def __init__(self, length: int):
        self._length = length
        self._buffer = np.zeros(length, dtype=np.float64)
        self._delimiter = 0      # next write position
        self._is_full = False

    def add_value(self, val: float):
        self._buffer[self._delimiter] = float(val)
        self._delimiter = (self._delimiter + 1) % self._length
        if not self._is_full and self._delimiter == 0:
            self._is_full = True

    def get_as_numpy_array(self) -> np.ndarray:
        """Return elements in insertion order (oldest → newest)."""
        if not self._is_full:
            return self._buffer[:self._delimiter].copy()
        idx = np.arange(self._delimiter, self._delimiter + self._length) % self._length
        return self._buffer[idx].copy()

    def get_last_value(self) -> float:
        if self._delimiter == 0 and not self._is_full:
            return np.nan
        pos = (self._delimiter - 1) % self._length
        return float(self._buffer[pos])

    @property
    def is_full(self) -> bool:
        return self._is_full

    @property
    def is_empty(self) -> bool:
        return not self._is_full and self._delimiter == 0

    @property
    def length(self) -> int:
        return self._length

    @length.setter
    def length(self, value: int):
        """Resize buffer, preserving the most recent `value` elements."""
        data = self.get_as_numpy_array()
        self._length = value
        self._buffer = np.zeros(value, dtype=np.float64)
        self._delimiter = 0
        self._is_full = False
        for val in data[-value:]:
            self.add_value(val)

    @property
    def mean_value(self) -> float:
        if not self._is_full:
            return np.nan
        return float(np.mean(self.get_as_numpy_array()))

    @property
    def std_dev(self) -> float:
        if not self._is_full:
            return np.nan
        return float(np.std(self.get_as_numpy_array()))

    @property
    def variance(self) -> float:
        if not self._is_full:
            return np.nan
        return float(np.var(self.get_as_numpy_array()))
