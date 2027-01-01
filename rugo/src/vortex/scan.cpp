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
        case DRAKEN_VARCHAR: case DRAKEN_NVARCHAR: case DRAKEN_VARBINARY: return DK_VARCHAR;
        case DRAKEN_DECIMAL: return DK_INT64;   // unscaled; the plan's logical_coerce retags it
        case DRAKEN_DECIMAL128: return DK_DECIMAL128;
        case DRAKEN_ARRAY: return DK_ARRAY;
        default: return -1;
    }
}

// The dictionary form of a direct kind decode_dictionary_column can give.
int dictionary_kind(int dk) {
    switch (dk) {
        case DK_INT8: return DK_INT8_DICT;
        case DK_INT16: return DK_INT16_DICT;
        case DK_INT32: return DK_INT32_DICT;
        case DK_INT64: return DK_INT64_DICT;
        case DK_UINT8: return DK_UINT8_DICT;
        case DK_UINT16: return DK_UINT16_DICT;
        case DK_UINT32: return DK_UINT32_DICT;
        case DK_UINT64: return DK_UINT64_DICT;
        case DK_FLOAT32: return DK_FLOAT32_DICT;
        case DK_FLOAT64: return DK_FLOAT64_DICT;
        case DK_VARCHAR: return DK_VARCHAR_DICT;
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

namespace {

// A file being opened: where it is, and (remote) its tail read.
struct VortexScanOpen {
    const std::string* path = nullptr;
    const std::string* url = nullptr;
    const std::string* version = nullptr;
    uint64_t size = 0;
    std::vector<uint8_t> tail;
};

#ifdef RUGO_ENABLE_HTTP
// Every remote file's tail (§9.17 R5): the last kTailRead bytes of each in one batch, then, in
// one more batch, the earlier bytes of any whose tail starts before that.
void open_remote_tails(std::vector<VortexScanOpen>& open, const RemoteAccess& access) {
    std::vector<RangeRead> reads;
    std::vector<size_t> who;
    for (size_t i = 0; i < open.size(); ++i) {
        if (open[i].url->empty()) continue;
        const uint64_t size = open[i].size;
        reads.push_back(RangeRead{open[i].url, open[i].path, open[i].version, size - std::min<uint64_t>(size, kTailRead), size});
        who.push_back(i);
    }
    if (reads.empty()) return;
    Fetched first = fetch_ranges(reads, access);
    std::vector<RangeRead> again;
    std::vector<size_t> again_who;
    for (size_t k = 0; k < reads.size(); ++k) {
        VortexScanOpen& o = open[who[k]];
        const uint64_t len = reads[k].end - reads[k].start;
        uint64_t start;
        try {
            start = tail_read_start(first.bytes(k), len, o.size);
        } catch (const std::runtime_error& e) {
            fail(*o.path + ": " + e.what());
        }
        if (start >= reads[k].start) {
            o.tail.assign(first.bytes(k), first.bytes(k) + len);
        } else {
            again.push_back(RangeRead{o.url, o.path, o.version, start, o.size});
            again_who.push_back(who[k]);
        }
    }
    if (again.empty()) return;
    Fetched second = fetch_ranges(again, access);
    for (size_t k = 0; k < again.size(); ++k)
        open[again_who[k]].tail.assign(second.bytes(k), second.bytes(k) + (again[k].end - again[k].start));
}
#endif

}  // namespace

VortexScan::VortexScan(std::vector<std::string> paths, ScanSources sources, std::vector<std::string> columns,
                       uint64_t unit_rows, const std::vector<PruneTerm>& terms)
    : columns_(std::move(columns)) {
    for (const PruneTerm& t : terms)
        if (t.column >= columns_.size() || t.values.empty() || static_cast<uint8_t>(t.op) > 6) fail("a malformed prune term");
    if (unit_rows == 0 || unit_rows % 8192 != 0) fail("a scan unit must be a positive multiple of 8192 rows");
    if (sources.urls.size() != paths.size() || sources.sizes.size() != paths.size() ||
        sources.versions.size() != paths.size())
        fail("the scan's sources are not parallel to its paths");
#ifdef RUGO_ENABLE_HTTP
    access_ = sources.access;
#endif
    std::vector<VortexScanOpen> open(paths.size());
    for (size_t i = 0; i < paths.size(); ++i) {
        open[i] = VortexScanOpen{&paths[i], &sources.urls[i], &sources.versions[i], sources.sizes[i], {}};
        if (sources.urls[i].empty()) continue;
#ifndef RUGO_ENABLE_HTTP
        fail(paths[i] + " is remote, and this build of rugo reads local files only");
#endif
        if (sources.sizes[i] == 0) fail(paths[i] + " is remote and its size is not known");
    }
#ifdef RUGO_ENABLE_HTTP
    open_remote_tails(open, access_);
#endif
    files_.reserve(paths.size());
    for (size_t i = 0; i < paths.size(); ++i) {
        OpenFile f;
        f.path = paths[i];
        f.url = sources.urls[i];
        f.version = sources.versions[i];
        try {
            if (f.url.empty()) {
                f.handle = LocalFileTable::instance().get(f.path);
                void* base = nullptr;
                size_t len = 0;
                if (!f.handle->mapping(base, len)) fail("cannot open or map the file");
                const auto* data = static_cast<const uint8_t*>(base);
                f.size = len;
                f.tail = std::make_unique<FileTail>(data, len, len);
                f.segments = whole_file_segments(*f.tail, data, len);
            } else {
                f.size = open[i].size;
                f.tail = std::make_unique<FileTail>(open[i].tail.data(), open[i].tail.size(), f.size);
            }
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
                Segments zs;
                zoned = column_zone_bounds(*f.tail, zone_table_for(f, f.fields[t.column], zs), f.fields[t.column], zb);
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
            // cut on the file's unit_rows grid, not from kb: our writer's chunks sit on it, and a unit
            // straddling two chunks decodes both chunks' whole dictionaries
            for (uint64_t b = kb, e; b < ke; b = e) {
                e = std::min(ke, (b / unit_rows + 1) * unit_rows);
                units_.push_back(ScanUnit{fi, b, e});
            }
        }
        rows_pruned_ += rows - kept;
    }
}

std::string VortexScan::column_refusal(size_t column) const {
    if (column >= columns_.size()) fail("column_refusal: column " + std::to_string(column) + " is not projected");
    const OpenFile& f = files_.front();
    std::string refusal;
    ColumnInfo info;
    column_draken_type(f.tail->dtype.children[f.fields[column]], refusal, info);
    return refusal;
}

std::vector<UnitKeyBounds> VortexScan::unit_key_bounds(size_t column) const {
    if (column >= columns_.size()) fail("unit_key_bounds: no column " + std::to_string(column));
    std::vector<UnitKeyBounds> out(units_.size());
    uint32_t loaded = UINT32_MAX;
    ZoneBounds zb;
    bool zoned = false;
    for (size_t i = 0; i < units_.size(); ++i) {
        const ScanUnit& u = units_[i];
        if (u.file != loaded) {
            const OpenFile& f = files_[u.file];
            zb = ZoneBounds();
            try {
                Segments zs;
                zoned = column_zone_bounds(*f.tail, zone_table_for(f, f.fields[column], zs), f.fields[column], zb);
            } catch (const std::runtime_error& e) {
                fail(f.path + ", column '" + columns_[column] + "' zone table: " + e.what());
            }
            loaded = u.file;
        }
        if (!zoned) continue;
        UnitKeyBounds& b = out[i];
        b.bounded = true;
        b.nulls_known = !zb.null_count.empty();
        const uint64_t last = std::min<uint64_t>((u.end - 1) / zb.zone_len, zb.has_value.size() - 1);
        for (uint64_t z = u.begin / zb.zone_len; z <= last; ++z) {
            if (b.nulls_known) b.nulls += zb.null_count[z];
            if (!zb.has_value[z]) continue;
            if (!b.any_value || zb.min[z] < b.min) b.min = zb.min[z];
            if (!b.any_value || zb.max[z] > b.max) b.max = zb.max[z];
            b.any_value = true;
        }
    }
    return out;
}

void VortexScan::segments_for(const OpenFile& f, const std::vector<uint32_t>& want, Segments& out) const {
#ifdef RUGO_ENABLE_HTTP
    out.table.assign(f.tail->segments.size(), nullptr);
    std::vector<uint32_t> ids = want;
    std::sort(ids.begin(), ids.end());
    ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
    std::vector<RangeRead> reads;
    reads.reserve(ids.size());
    for (const uint32_t id : ids) {
        if (id >= f.tail->segments.size()) fail(f.path + ": no segment " + std::to_string(id));
        const SegmentSpec& s = f.tail->segments[id];
        if (s.length == 0) continue;   // nothing to read; any non-null pointer serves
        reads.push_back(RangeRead{&f.url, &f.path, &f.version, s.offset, s.offset + s.length});
    }
    if (!reads.empty()) out.held = fetch_ranges(reads, access_);
    static const uint8_t kEmpty = 0;
    size_t k = 0;
    for (const uint32_t id : ids)
        out.table[id] = f.tail->segments[id].length == 0 ? &kEmpty : out.held.bytes(k++);
#else
    (void)want;
    fail(f.path + " is remote, and this build of rugo reads local files only");
#endif
}

const SegmentTable& VortexScan::zone_table_for(const OpenFile& f, size_t field, Segments& holder) const {
    if (f.url.empty()) return f.segments;
    std::vector<uint32_t> want;
    zone_segments(*f.tail, field, want);
    segments_for(f, want, holder);
    return holder.table;
}

void VortexScan::decode_unit(size_t i, MorselRef& out) const {
    const ScanUnit& u = units_.at(i);
    decode_rows(u.file, u.begin, u.end, out);
    out.unit_idx = static_cast<int>(i);
}

void VortexScan::decode_rows(uint32_t file, uint64_t begin, uint64_t end, MorselRef& out) const {
    if (file >= files_.size()) fail("decode_rows: no file " + std::to_string(file));
    const OpenFile& f = files_[file];
    if (begin >= end || end > f.tail->row_count())
        fail(f.path + ": rows [" + std::to_string(begin) + ", " + std::to_string(end) + ") are not in the file");
    const ScanUnit u{file, begin, end};
    out.path = f.path;
    out.unit_idx = -1;
    out.free_fn = &draken_free;
    out.column_names = columns_;
    out.columns.clear();
    out.columns.resize(columns_.size());
    Segments segs;
    if (!f.url.empty()) {
        std::vector<uint32_t> want;
        try {
            for (size_t c = 0; c < columns_.size(); ++c) column_segments(*f.tail, f.fields[c], u.begin, u.end, want);
        } catch (const std::runtime_error& e) {
            fail(f.path + ": " + e.what());
        }
        segments_for(f, want, segs);
    }
    const SegmentTable& table = f.url.empty() ? f.segments : segs.table;
    for (size_t c = 0; c < columns_.size(); ++c) {
        avro::AvroColumn col;
        try {
            if (!decode_dictionary_column(*f.tail, table, f.fields[c], u.begin, u.end, col))
                col = decode_column(*f.tail, table, f.fields[c], u.begin, u.end);
        } catch (const std::runtime_error& e) {
            fail(f.path + ", column '" + columns_[c] + "': " + e.what());
        }
        ColumnOut& o = out.columns[c];
        const int dk = col.codes == nullptr ? direct_kind(col.type) : dictionary_kind(direct_kind(col.type));
        if (dk < 0) fail(f.path + ", column '" + columns_[c] + "': no scan output for its Draken type");
        o.direct_kind = dk;
        o.length = col.length;
        o.dec_precision = col.precision;
        o.dec_scale = col.scale;
        if (dk == DK_ARRAY) {   // the array owns its validity; the ColumnOut holds none of its buffers
            o.nested = std::make_shared<avro::AvroColumn>(std::move(col));
            continue;
        }
        o.validity = col.validity;
        o.codes = col.codes;
        o.data_length = col.dict_len;
        if (dk == DK_VARCHAR || dk == DK_VARCHAR_DICT) {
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
