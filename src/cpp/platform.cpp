// src/cpp/platform.cpp
// Platform-specific system information functions.
//
// All symbols are defined inside namespace opteryx_platform to match the
// declarations in platform.h and the `cdef extern ... namespace "opteryx_platform"`
// block in platform.pyx.
//
// Supported targets:
// - macOS ARM64
// - Linux x86_64

#include "platform.h"
#include "core/host_cpus.h"  // HOST_CPU_COUNT override

#if defined(__APPLE__)
#include <sys/param.h>
#include <sys/sysctl.h>
#include <mach/mach.h>
#include <unistd.h>
#endif

#if defined(__linux__)
#include <fstream>
#include <sstream>
#include <string>
#include <unistd.h>
#endif

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <string>

namespace opteryx_platform {

uint64_t get_virtual_memory_total_bytes() noexcept {
#if defined(__APPLE__)
    int64_t mem = 0;
    size_t size = sizeof(mem);
    int mib[] = {CTL_HW, HW_MEMSIZE};
    if (sysctl(mib, 2, &mem, &size, nullptr, 0) == 0 && mem > 0) {
        return static_cast<uint64_t>(mem);
    }
    return 0;
#elif defined(__linux__)
    std::ifstream meminfo("/proc/meminfo");
    if (meminfo) {
        std::string line;
        while (std::getline(meminfo, line)) {
            if (line.rfind("MemTotal:", 0) == 0) {
                std::istringstream iss(line.substr(9));
                uint64_t kb = 0;
                iss >> kb;
                return kb * 1024ULL;
            }
        }
    }
    const long pages = sysconf(_SC_PHYS_PAGES);
    const long page_size = sysconf(_SC_PAGESIZE);
    if (pages > 0 && page_size > 0) {
        return static_cast<uint64_t>(pages) * static_cast<uint64_t>(page_size);
    }
    return 0;
#else
    return 0;
#endif
}

uint64_t get_physical_memory_total_bytes() noexcept {
    return get_virtual_memory_total_bytes();
}

// Defined before get_free_memory_bytes so it can be called without a forward
// declaration.
uint64_t get_page_size_bytes() noexcept {
#if defined(__APPLE__) || defined(__linux__)
    const long page_size = sysconf(_SC_PAGESIZE);
    if (page_size > 0) {
        return static_cast<uint64_t>(page_size);
    }
    return 0;
#else
    return 0;
#endif
}

uint64_t get_free_memory_bytes() noexcept {
#if defined(__APPLE__)
    // VM_FREE_COUNT is a struct field, not a sysctl MIB constant.  Use the
    // Mach host_statistics64 API to obtain the free page count.
    mach_msg_type_number_t count = HOST_VM_INFO64_COUNT;
    vm_statistics64_data_t vm_stats;
    if (host_statistics64(mach_host_self(), HOST_VM_INFO64,
                          (host_info64_t)&vm_stats, &count) == KERN_SUCCESS) {
        const uint64_t page_size = get_page_size_bytes();
        if (page_size > 0) {
            return static_cast<uint64_t>(vm_stats.free_count) * page_size;
        }
    }
    const uint64_t phys = get_physical_memory_total_bytes();
    return phys / 4;
#elif defined(__linux__)
    std::ifstream meminfo("/proc/meminfo");
    if (meminfo) {
        std::string line;
        uint64_t available_kb = 0;
        uint64_t free_kb = 0;
        uint64_t buffers_kb = 0;
        uint64_t cached_kb = 0;
        while (std::getline(meminfo, line)) {
            if (line.rfind("MemAvailable:", 0) == 0) {
                std::istringstream iss(line.substr(13));
                iss >> available_kb;
            } else if (line.rfind("MemFree:", 0) == 0) {
                std::istringstream iss(line.substr(8));
                iss >> free_kb;
            } else if (line.rfind("Buffers:", 0) == 0) {
                std::istringstream iss(line.substr(8));
                iss >> buffers_kb;
            } else if (line.rfind("Cached:", 0) == 0) {
                std::istringstream iss(line.substr(7));
                iss >> cached_kb;
            }
        }
        if (available_kb > 0) {
            return available_kb * 1024ULL;
        }
        return (free_kb + buffers_kb + cached_kb) * 1024ULL;
    }
    const long pages = sysconf(_SC_AVPHYS_PAGES);
    const long page_size = sysconf(_SC_PAGESIZE);
    if (pages > 0 && page_size > 0) {
        return static_cast<uint64_t>(pages) * static_cast<uint64_t>(page_size);
    }
    return 0;
#else
    return 0;
#endif
}

uint64_t get_used_memory_bytes() noexcept {
    const uint64_t total = get_physical_memory_total_bytes();
    const uint64_t free = get_free_memory_bytes();
    if (total == 0 || free >= total) {
        return 0;
    }
    return total - free;
}

uint64_t get_cgroup_memory_limit_bytes() noexcept {
#if defined(__linux__)
    // cgroup v2: single unified file, "max" when unconstrained.
    {
        std::ifstream f("/sys/fs/cgroup/memory.max");
        if (f) {
            std::string val;
            f >> val;
            if (!val.empty() && val != "max") {
                uint64_t limit = 0;
                std::istringstream iss(val);
                iss >> limit;
                if (limit > 0) {
                    return limit;
                }
            }
            return 0;
        }
    }
    // cgroup v1: "unlimited" is reported as a huge page-aligned sentinel
    // (close to LONG_MAX), not a real byte count — anything above 1 PiB is
    // that sentinel, not an actual container limit.
    {
        std::ifstream f("/sys/fs/cgroup/memory/memory.limit_in_bytes");
        if (f) {
            uint64_t limit = 0;
            f >> limit;
            const uint64_t one_pebibyte = 1ULL << 50;
            if (limit > 0 && limit < one_pebibyte) {
                return limit;
            }
            return 0;
        }
    }
    return 0;
#else
    return 0;
#endif
}

int get_cpu_count() noexcept {
    if (const unsigned o = draken_host_cpu_override()) return static_cast<int>(o);
#if defined(__APPLE__) || defined(__linux__)
    const long n = sysconf(_SC_NPROCESSORS_ONLN);
    return n > 0 ? static_cast<int>(n) : 0;
#else
    return 0;
#endif
}

// ---------------------------------------------------------------------------
// CPU cache topology.
//
// Reported for cpu0 and taken to describe every core: the sizes we care about
// (the ones a worker's working set has to fit in) are uniform across cores, and a
// heterogeneous core would make "the" L2 a question this table cannot answer.
// ---------------------------------------------------------------------------
namespace {

#if defined(__linux__)
// "32K" / "8192K" / "8M" as sysfs spells a cache size. Returns 0 on anything else.
uint64_t parse_cache_size(const std::string& text) {
    if (text.empty()) return 0;
    char* end = nullptr;
    const unsigned long value = std::strtoul(text.c_str(), &end, 10);
    if (end == text.c_str() || value == 0) return 0;
    uint64_t bytes = value;
    if (*end == 'K') bytes *= 1024ULL;
    else if (*end == 'M') bytes *= 1024ULL * 1024ULL;
    else if (*end == 'G') bytes *= 1024ULL * 1024ULL * 1024ULL;
    else if (*end != '\0') return 0;
    return bytes;
}

// "0-5,12-17" -> how many CPUs that names.
int count_cpu_list(const std::string& text) {
    int count = 0;
    std::stringstream stream(text);
    std::string part;
    while (std::getline(stream, part, ',')) {
        const auto dash = part.find('-');
        if (dash == std::string::npos) {
            count += 1;
        } else {
            const int from = std::atoi(part.c_str());
            const int to = std::atoi(part.c_str() + dash + 1);
            if (to >= from) count += to - from + 1;
        }
    }
    return count;
}

struct CpuCache {
    uint64_t l1d = 0, l1i = 0, l2 = 0;
    int l2_shared = 0;
};

CpuCache read_linux_cache() {
    CpuCache cache;
    for (int index = 0; index < 8; ++index) {
        const std::string dir = "/sys/devices/system/cpu/cpu0/cache/index" + std::to_string(index);
        std::ifstream level_file(dir + "/level");
        std::ifstream type_file(dir + "/type");
        std::ifstream size_file(dir + "/size");
        if (!level_file || !type_file || !size_file) break;
        int level = 0;
        std::string type, size;
        level_file >> level;
        std::getline(type_file, type);
        std::getline(size_file, size);
        const uint64_t bytes = parse_cache_size(size);
        if (level == 1 && type == "Data") cache.l1d = bytes;
        else if (level == 1 && type == "Instruction") cache.l1i = bytes;
        else if (level == 2 && (type == "Unified" || type == "Data")) {
            cache.l2 = bytes;
            std::ifstream shared(dir + "/shared_cpu_list");
            std::string list;
            if (shared && std::getline(shared, list)) cache.l2_shared = count_cpu_list(list);
        }
    }
    return cache;
}
#endif

#if defined(__APPLE__)
uint64_t sysctl_u64(const char* name) {
    uint64_t value = 0;
    size_t size = sizeof(value);
    if (sysctlbyname(name, &value, &size, nullptr, 0) != 0) return 0;
    return value;
}
#endif

struct CacheProbe {
    uint64_t l1d, l1i, l2;
    int l2_shared;
};

const CacheProbe& probe_cache() {
    static const CacheProbe probed = [] {
        CacheProbe probe{};
#if defined(__linux__)
        const CpuCache cache = read_linux_cache();
        probe = {cache.l1d, cache.l1i, cache.l2, cache.l2_shared};
#elif defined(__APPLE__)
        probe.l1d = sysctl_u64("hw.l1dcachesize");
        probe.l1i = sysctl_u64("hw.l1icachesize");
        probe.l2 = sysctl_u64("hw.l2cachesize");
        // hw.cacheconfig is uint64_t[10]: [0] counts all logical CPUs, and [level] is how
        // many share that cache level. [2] is the L2.
        uint64_t sharing[10] = {};
        size_t size = sizeof(sharing);
        if (sysctlbyname("hw.cacheconfig", sharing, &size, nullptr, 0) == 0
                && size >= 3 * sizeof(uint64_t) && sharing[2] <= 65536) {
            probe.l2_shared = static_cast<int>(sharing[2]);
        }
#endif
        return probe;
    }();
    return probed;
}

}  // namespace

uint64_t get_l1d_cache_bytes() noexcept { return probe_cache().l1d; }
uint64_t get_l1i_cache_bytes() noexcept { return probe_cache().l1i; }
uint64_t get_l2_cache_bytes() noexcept { return probe_cache().l2; }
int get_l2_shared_cpus() noexcept { return probe_cache().l2_shared; }

int is_macos() noexcept {
#if defined(__APPLE__)
    return 1;
#else
    return 0;
#endif
}

int is_linux() noexcept {
#if defined(__linux__)
    return 1;
#else
    return 0;
#endif
}

double get_memory_utilization() noexcept {
    const uint64_t total = get_physical_memory_total_bytes();
    const uint64_t free = get_free_memory_bytes();
    if (total == 0 || free >= total) {
        return 0.0;
    }
    return static_cast<double>(total - free) / static_cast<double>(total);
}

double get_memory_free_fraction() noexcept {
    const uint64_t total = get_physical_memory_total_bytes();
    const uint64_t free = get_free_memory_bytes();
    if (total == 0) {
        return 0.0;
    }
    return static_cast<double>(free) / static_cast<double>(total);
}

}  // namespace opteryx_platform