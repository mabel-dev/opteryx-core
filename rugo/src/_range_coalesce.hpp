#pragma once
// Remote range coalescing, shared by rugo's Parquet and Vortex scans
// (docs/VORTEX_FORMAT_PROPOSAL.md §9.17 R3; moved verbatim from ParquetIOPipeline::coalesce_into).
// Pure: byte ranges in, merged GET ranges out.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace rugo {

// One byte run [start, end) to fetch; `slot` is the caller's, carried through.
struct CoalesceExtent { int64_t start, end; size_t slot; };
// One merged GET [start, end): `useful` bytes of it are extents', `extents` index them.
struct CoalesceGroup { int64_t start, end, useful; std::vector<size_t> extents; };

// Merge `extents` (in any order) into `groups`, in byte order. A run merges into the previous
// group while the merged span stays within `max_bytes` (0 = unbounded) and either the gap is at
// most `gap_bytes` or the bytes thrown away stay within `waste_ratio` of the bytes needed.
inline void coalesce_ranges(const std::vector<CoalesceExtent>& extents, double waste_ratio,
                            int64_t max_bytes_in, int64_t gap_bytes, std::vector<CoalesceGroup>& groups) {
    std::vector<size_t> order(extents.size());
    for (size_t i = 0; i < order.size(); ++i) order[i] = i;
    std::sort(order.begin(), order.end(),
              [&](size_t a, size_t b) { return extents[a].start < extents[b].start; });

    const int64_t max_bytes = max_bytes_in > 0
        ? max_bytes_in : std::numeric_limits<int64_t>::max();
    for (size_t k = 0; k < order.size(); ++k) {
        const size_t  x = order[k];
        const int64_t st = extents[x].start, e = extents[x].end;
        const int64_t len = e - st;
        bool merged = false;
        if (!groups.empty()) {
            CoalesceGroup& g = groups.back();
            const int64_t ne      = std::max(g.end, e);
            const int64_t nspan   = ne - g.start;
            const int64_t nuseful = g.useful + len;
            const int64_t nwaste  = nspan - nuseful;
            const int64_t gap     = st > g.end ? st - g.end : 0;
            if (nspan <= max_bytes &&
                (gap <= gap_bytes ||
                 static_cast<double>(nwaste) <=
                     waste_ratio * static_cast<double>(nuseful))) {
                g.end = ne; g.useful = nuseful; g.extents.push_back(x);
                merged = true;
            }
        }
        if (!merged)
            groups.push_back(CoalesceGroup{st, e, len, {x}});
    }
}

}  // namespace rugo
