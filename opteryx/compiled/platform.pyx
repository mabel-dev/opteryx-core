# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False
# cython: optimize.use_switch=True
# cython: optimize.unpack_method_calls=True

# distutils: language = c++
# distutils: sources = src/cpp/platform.cpp
"""
Cython wrapper for platform-specific system information implemented in C++.

This module exposes a small, dependency-free API for querying:
- total/physical/free/used memory (bytes)
- page size (bytes)
- CPU count (hardware threads)
- OS checks (macOS/Linux)
- memory utilization metrics (fractions)
"""

from libc.stdint cimport uint64_t

cdef extern from "platform.h" namespace "opteryx_platform":
    uint64_t get_virtual_memory_total_bytes() noexcept
    uint64_t get_physical_memory_total_bytes() noexcept
    uint64_t get_free_memory_bytes() noexcept
    uint64_t get_used_memory_bytes() noexcept
    uint64_t get_cgroup_memory_limit_bytes() noexcept
    uint64_t get_page_size_bytes() noexcept
    int get_cpu_count() noexcept
    uint64_t get_l1d_cache_bytes() noexcept
    uint64_t get_l1i_cache_bytes() noexcept
    uint64_t get_l2_cache_bytes() noexcept
    int get_l2_shared_cpus() noexcept
    int is_macos() noexcept
    int is_linux() noexcept
    double get_memory_utilization() noexcept
    double get_memory_free_fraction() noexcept


def physical_memory_total_bytes() -> int:
    """Total physical (RAM) memory in bytes."""
    return int(get_physical_memory_total_bytes())


def cgroup_memory_limit_bytes() -> int:
    """Cgroup memory limit in bytes; 0 when unconstrained or undetected."""
    return int(get_cgroup_memory_limit_bytes())


# -------------------------
# CPU / OS wrappers
# -------------------------
def cpu_count() -> int:
    """Number of hardware threads (logical CPUs)."""
    return int(get_cpu_count())


def l1d_cache_bytes() -> int:
    """L1 data cache of one core, in bytes; 0 when undetectable."""
    return int(get_l1d_cache_bytes())


def l1i_cache_bytes() -> int:
    """L1 instruction cache of one core, in bytes; 0 when undetectable."""
    return int(get_l1i_cache_bytes())


def l2_cache_bytes() -> int:
    """L2 cache size in bytes; 0 when undetectable. See l2_shared_cpus for whether it is per core."""
    return int(get_l2_cache_bytes())


def l2_shared_cpus() -> int:
    """Logical CPUs sharing the L2; 1 is private to the core, 0 when undetectable."""
    return int(get_l2_shared_cpus())

