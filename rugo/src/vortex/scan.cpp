// rugo/src/vortex/scan.cpp — see scan.hpp.

#include "scan.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

#include "core/alloc.h"
#include "decode.hpp"
#include "flatbuf.hpp"   // fail()

namespace rugo::vortex {

namespace {

// The same type, nullability aside: a later file may carry nulls the first did not.
bool same_type(const DType& a, const DType& b) {
    if (a.kind != b.kind || a.ptype != b.ptype || a.precision != b.precision || a.scale != b.scale ||
        a.size != b.size || a.ext_id != b.ext_id || a.ext_metadata != b.ext_metadata ||
        a.names != b.names || a.children.size() != b.children.size())
        return false;
    for (size_t i = 0; i < a.children.size(); ++i)
        if (!same_type(a.children[i], b.children[i])) return false;
    return true;
}

// The direct kind a decoded column travels as. DATE32 and TIMESTAMP64 travel as their
// integer storage; the plan's logical_coerce retags them, as it does for Parquet.
int direct_kind(DrakenType t) {
    switch (t) {
        case DRAKEN_INT8: return DK_INT8;
        case DRAKEN_INT16: return DK_INT16;
        case DRAKEN_INT32: case DRAKEN_DATE32: return DK_INT32;
        case DRAKEN_INT64: case DRAKEN_TIMESTAMP64: return DK_INT64;
        case DRAKEN_UINT8: return DK_UINT8;
        case DRAKEN_UINT16: return DK_UINT16;
        case DRAKEN_UINT32: return DK_UINT32;
        case DRAKEN_UINT64: return DK_UINT64;
        case DRAKEN_FLOAT32: return DK_FLOAT32;
        case DRAKEN_FLOAT64: return DK_FLOAT64;
        case DRAKEN_BOOL: return DK_BOOL;   // positional bits, LSB first, as DK_BOOL expects
        case DRAKEN_VARCHAR: case DRAKEN_VARBINARY: return DK_VARCHAR;
        default: return -1;
    }
}

// Whether zone z may hold a value passing `t`. A zone with no non-null value passes no comparison.
bool zone_may_match(const ZoneBounds& zb, uint64_t z, const PruneTerm& t) {
    if (!zb.has_value[z]) return false;
    const int64_t lo = zb.min[z], hi = zb.max[z], v = t.values[0];
    switch (t.op) {
        case PruneOp::Eq: return v >= lo && v <= hi;
        case PruneOp::NotEq: return !(lo == hi && lo == v);
        case PruneOp::Gt: return hi > v;
        case PruneOp::GtEq: return hi >= v;
        case PruneOp::Lt: return lo < v;
        case PruneOp::LtEq: return lo <= v;
        case PruneOp::InList:
            for (const int64_t x : t.values)
                if (x >= lo && x <= hi) return true;
            return false;
    }
    return true;
}

using Ranges = std::vector<std::pair<uint64_t, uint64_t>>;   // sorted, disjoint [begin, end)

Ranges intersect(const Ranges& a, const Ranges& b) {
    Ranges out;
    size_t i = 0, j = 0;
    while (i < a.size() && j < b.size()) {
        const uint64_t lo = std::max(a[i].first, b[j].first), hi = std::min(a[i].second, b[j].second);
        if (lo < hi) out.emplace_back(lo, hi);
        if (a[i].second < b[j].second) ++i;
        else ++j;
    }
    return out;
}

}  // namespace

VortexScan::VortexScan(std::vector<std::string> paths, std::vector<std::string> columns, uint64_t unit_rows,
                       const std::vector<PruneTerm>& terms)
    : columns_(std::move(columns)) {
    for (const PruneTerm& t : terms)
        if (t.column >= columns_.size() || t.values.empty() || static_cast<uint8_t>(t.op) > 6) fail("a malformed prune term");
    if (unit_rows == 0 || unit_rows % 8192 != 0) fail("a scan unit must be a positive multiple of 8192 rows");
    files_.reserve(paths.size());
    for (std::string& path : paths) {
        OpenFile f;
        f.path = std::move(path);
        f.handle = LocalFileTable::instance().get(f.path);
        void* base = nullptr;
        size_t len = 0;
        // shortcut: a file that cannot be mapped is refused; Parquet preads instead. Add the
        // pread path with remote reads, which need ranged reads anyway.
        if (!f.handle->mapping(base, len)) fail("cannot open or map " + f.path);
        f.data = static_cast<const uint8_t*>(base);
        f.size = len;
        try {
            f.tail = std::make_unique<FileTail>(f.data, f.size, f.size);
        } catch (const std::runtime_error& e) {
            fail(f.path + ": " + e.what());
        }
        const DType& root = f.tail->dtype;
        if (root.kind != DTypeKind::Struct) fail(f.path + ": the file's dtype is not a struct");
        for (const std::string& name : columns_) {
            const auto it = std::find(root.names.begin(), root.names.end(), name);
            if (it == root.names.end()) fail(f.path + " has no column '" + name + "'");
            f.fields.push_back(static_cast<size_t>(it - root.names.begin()));
        }
        if (!files_.empty()) {
            const OpenFile& first = files_.front();
            for (size_t c = 0; c < columns_.size(); ++c)
                if (!same_type(first.tail->dtype.children[first.fields[c]], root.children[f.fields[c]]))
                    fail(f.path + ": column '" + columns_[c] + "' has a different type than in " + first.path);
        }
        files_.push_back(std::move(f));
    }
    for (uint32_t fi = 0; fi < files_.size(); ++fi) {
        const OpenFile& f = files_[fi];
        const uint64_t rows = f.tail->row_count();
        total_rows_ += rows;
        Ranges keep{{0, rows}};
        for (const PruneTerm& t : terms) {
            ZoneBounds zb;
            bool zoned = false;
            try {
                zoned = column_zone_bounds(*f.tail, f.data, f.size, f.fields[t.column], zb);
            } catch (const std::runtime_error& e) {
                fail(f.path + ", column '" + columns_[t.column] + "' zone table: " + e.what());
            }
            if (!zoned) continue;
            Ranges may;
            for (uint64_t z = 0; z < zb.has_value.size(); ++z) {
                if (!zone_may_match(zb, z, t)) continue;
                const uint64_t b = z * zb.zone_len, e = std::min(rows, b + zb.zone_len);
                if (!may.empty() && may.back().second == b) may.back().second = e;
                else may.emplace_back(b, e);
            }
            keep = intersect(keep, may);
        }
        uint64_t kept = 0;
        for (const auto& [kb, ke] : keep) {
            kept += ke - kb;
            for (uint64_t b = kb; b < ke; b += unit_rows) units_.push_back(ScanUnit{fi, b, std::min(ke, b + unit_rows)});
        }
        rows_pruned_ += rows - kept;
    }
}

void VortexScan::decode_unit(size_t i, MorselRef& out) const {
    const ScanUnit& u = units_.at(i);
    const OpenFile& f = files_[u.file];
    out.path = f.path;
    out.unit_idx = static_cast<int>(i);
    out.free_fn = &draken_free;
    out.column_names = columns_;
    out.columns.clear();
    out.columns.resize(columns_.size());
    for (size_t c = 0; c < columns_.size(); ++c) {
        avro::AvroColumn col;
        try {
            col = decode_column(*f.tail, f.data, f.size, f.fields[c], u.begin, u.end);
        } catch (const std::runtime_error& e) {
            fail(f.path + ", column '" + columns_[c] + "': " + e.what());
        }
        ColumnOut& o = out.columns[c];
        const int dk = direct_kind(col.type);
        if (dk < 0) fail(f.path + ", column '" + columns_[c] + "': no scan output for its Draken type");
        o.direct_kind = dk;
        o.length = col.length;
        o.validity = col.validity;
        if (dk == DK_VARCHAR) {
            o.data = col.slots;
            o.arena = col.arena;
            o.arena_len = col.arena_len;
        } else {
            o.data = col.data;
        }
        col.disown();   // the buffers are the ColumnOut's now; its destructor frees what is not taken
    }
    out.success = true;
}

}  // namespace rugo::vortex
