#pragma once
// src/cpp/engine/native_parquet_chunk_sink.hpp — the parquet result writer
// (docs/NATIVE_RESULT_WRITE_PROPOSAL.md §2.2): a terminal sink that writes the
// query's result as parquet files and streams their bytes, in fixed-size chunks,
// onto a ChunkQueue. Everything but the IO is here; the consumer only forwards
// buffers.
//
// Per worker (§2.3, R2): one open file at a time. sink() holds morsels until a row
// group's rows (or its byte cap) are held, then encodes that row group from row
// ranges of the held morsels (no slice, no combine: _column_input_build.hpp) and cuts
// the writer's output into chunks. A file rolls once its encoded bytes pass the roll
// size. combine() writes the held tail and closes the file. finalize() encodes every
// closed file's statistics (file_stats.hpp) as manifest.parquet, files in close
// order (R8), and sends it as DONE.
//
// The engine names every file (R11): `prefix + file_id (zero-padded to width) +
// suffix`, the path the consumer uploads to and the path the manifest lists.
//
// Shortcut: a file rolls on the bytes the writer has RELEASED, which lag by up to
// one block (4 row groups) - a file can pass the roll size by that much. Upgrade:
// count the writer's buffered bytes too if file sizes need to be tight.
// Shortcut: FileStatsAccumulator spawns its own threads per row group, per worker,
// so dop workers oversubscribe the host during the stats pass. Upgrade: give it a
// thread budget (exec_dop-aware) if the sizing sweep shows it.

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "executor.hpp"
#include "chunk_event.hpp"                 // ChunkEvent, ChunkQueue
#include "_column_input_build.hpp"         // build_column_inputs, RowRange (rugo)
#include "_parquet_writer.hpp"             // StreamingParquetWriter, WriteParquet (rugo)
#include "core/vector_alloc.h"             // draken_vector_from_dense
#include "core/vector_owner.h"             // VectorOwner, OwnedBuffer
#include "native_varchar_pool_decode.hpp"  // emit_dense_string_column
#include "planner/file_stats.hpp"          // FileStatsAccumulator
#include "planner/manifest_encode.hpp"     // encode_manifest
#include "planner/native_manifest.hpp"     // NativeManifest, SketchStaging

extern "C" CxxMorsel* cxx_slice_c(const CxxMorsel* m, uint32_t start, uint32_t length);
extern "C" void cxx_morsel_delete(CxxMorsel* m);

namespace opteryx::engine {

struct ParquetWriteSpec {
    std::string path_prefix;
    std::string path_suffix;
    uint32_t id_width = 0;                 // file id zero-padded to this many digits
    uint32_t row_group_rows = 65536;
    uint64_t row_group_bytes = 64ull << 20;   // in-memory bytes held for one row group
    uint64_t file_bytes = 256ull << 20;       // roll a file past this many encoded bytes
    uint64_t chunk_bytes = 16ull << 20;       // every chunk but a file's last
};

namespace parquet_sink_detail {

// The manifest as parquet: the columns NativeManifest.to_parquet writes
// (native_manifest.pyx `_morsel(False, ...)`, in its order), with write_parquet's
// defaults - the catalog manifest format JobResultDataset reads (§2.7, R4).
inline std::unique_ptr<VectorOwner> scalar_owner(planner::EncodedScalar& c, uint32_t n) {
    DrakenVector v = draken_vector_from_dense(c.data, n, DRAKEN_INT64, c.validity);
    return std::make_unique<VectorOwner>(v, OwnedBuffer<void>(c.data), OwnedBuffer<uint8_t>(c.validity));
}

inline std::unique_ptr<VectorOwner> strings_owner(planner::EncodedStrings& c, uint8_t* validity, uint32_t n) {
    CxxColumn col;
    emit_dense_string_column(c.slots, n, c.arena, c.arena_len, validity, DRAKEN_VARCHAR, col);
    return std::make_unique<VectorOwner>(std::move(*col.own));
}

inline std::unique_ptr<VectorOwner> list_owner(planner::EncodedList& c, uint32_t n) {
    DrakenVector lv = draken_vector_from_dense(c.leaf, c.leaf_length, c.leaf_type, c.leaf_validity);
    auto leaf = std::make_unique<VectorOwner>(lv, OwnedBuffer<void>(c.leaf), OwnedBuffer<uint8_t>(c.leaf_validity));
    if (c.depth == 2) {
        DrakenVector mv = draken_vector_from_dense(c.mid_offsets, c.mid_length, DRAKEN_ARRAY, c.mid_validity);
        auto mid = std::make_unique<VectorOwner>(mv, OwnedBuffer<void>(c.mid_offsets),
                                                 OwnedBuffer<uint8_t>(c.mid_validity));
        mid->child_owner = std::move(leaf);
        leaf = std::move(mid);
    }
    DrakenVector pv = draken_vector_from_dense(c.offsets, n, DRAKEN_ARRAY, nullptr);
    auto parent = std::make_unique<VectorOwner>(pv, OwnedBuffer<void>(c.offsets), OwnedBuffer<uint8_t>(nullptr));
    parent->child_owner = std::move(leaf);
    return parent;
}

inline std::vector<uint8_t> manifest_parquet(const planner::NativeManifest& m) {
    planner::EncodedManifest e = planner::encode_manifest(m, {});
    const uint32_t n = e.rows;
    std::vector<std::string> names;
    std::vector<std::unique_ptr<VectorOwner>> owners;
    auto add = [&](const char* name, std::unique_ptr<VectorOwner> v) {
        names.emplace_back(name);
        owners.push_back(std::move(v));
    };
    add("file_path", strings_owner(e.file_path, nullptr, n));
    add("file_format", strings_owner(e.file_format, nullptr, n));
    add("record_count", scalar_owner(e.record_count, n));
    add("file_size_in_bytes", scalar_owner(e.file_size, n));
    add("uncompressed_size_in_bytes", scalar_owner(e.uncompressed_size, n));
    add("column_uncompressed_sizes_in_bytes", list_owner(e.column_sizes, n));
    add("null_counts", list_owner(e.null_counts, n));
    add("min_k_hashes", list_owner(e.min_k, n));
    add("histogram_counts", list_owner(e.histogram_counts, n));
    add("histogram_bins", scalar_owner(e.histogram_bins, n));
    add("min_values", list_owner(e.min_values, n));
    add("max_values", list_owner(e.max_values, n));
    add("field_ids", list_owner(e.field_ids, n));
    add("min_lengths", list_owner(e.min_lengths, n));
    add("max_lengths", list_owner(e.max_lengths, n));
    add("char_class_counts", list_owner(e.char_class_counts, n));
    add("char_total_bytes", list_owner(e.char_total_bytes, n));
    add("distinct_counts", list_owner(e.distinct_counts, n));
    add("element_min_values", list_owner(e.element_min_values, n));
    add("element_max_values", list_owner(e.element_max_values, n));
    add("element_min_k_hashes", list_owner(e.element_min_k_hashes, n));
    add("delete_file_path", strings_owner(e.delete_file_path, e.delete_file_path_validity, n));
    add("deleted_record_count", scalar_owner(e.deleted_record_count, n));
    add("delete_content_offset", scalar_owner(e.delete_content_offset, n));
    add("delete_content_size", scalar_owner(e.delete_content_size, n));
    add("row_group_count", scalar_owner(e.row_group_count, n));
    add("sums_hi", list_owner(e.sums_hi, n));
    add("sums_lo", list_owner(e.sums_lo, n));
    add("content_profiles", list_owner(e.content_profiles, n));

    rugo_pq_write::RowRange range;
    for (const auto& o : owners) range.columns.push_back(o.get());
    range.length = n;
    rugo_pq_write::BuildOptions opt;
    opt.use_dict = true;
    opt.bloom_all = true;
    opt.variant_sample_rows = 65536;
    rugo_pq_write::BuiltColumns built;
    rugo_pq_write::build_column_inputs(names, {range}, opt, nullptr, built);
    return rugo_pq_write::WriteParquet(built.cols, n, rugo_pq_write::CODEC_ZSTD, rugo_pq_write::PROFILE_FAST,
                                       nullptr, 65536, 0, true, 4, true, 0, 0, 0);
}

}  // namespace parquet_sink_detail

struct ParquetChunkGlobal : GlobalSinkState {
    struct ClosedFile {
        uint32_t file_id = 0;
        std::string path;
        int64_t rows = 0, size = 0, row_groups = 0;
        std::unique_ptr<planner::FileStatsAccumulator> stats;
    };
    std::shared_ptr<ChunkQueue> q;
    std::atomic<uint32_t> next_file{0};
    std::atomic<int64_t> rows_out{0};
    std::mutex mtx;
    std::vector<ClosedFile> closed;   // close order = the manifest's order (R8)
    std::string err;
    explicit ParquetChunkGlobal(std::shared_ptr<ChunkQueue> qq) : q(std::move(qq)) {}
};

struct ParquetChunkLocal : LocalSinkState {
    struct Held { MorselPtr m; uint32_t start; uint32_t length; double row_bytes; };
    std::vector<Held> held;            // morsel rows not yet written, in arrival order
    uint64_t held_rows = 0;
    double held_bytes = 0;
    // the open file
    std::unique_ptr<rugo_pq_write::StreamingParquetWriter> writer;
    std::unique_ptr<planner::FileStatsAccumulator> stats;
    rugo_pq_write::VariantShredState shred;
    uint32_t file_id = 0;
    std::string path;
    int64_t rows = 0, row_groups = 0, size = 0;
    std::vector<uint8_t> chunk;        // the chunk being filled
    bool abandoned = false;            // the consumer closed the queue: write nothing more
};

struct ParquetChunkSink : Sink {
    std::shared_ptr<ChunkQueue> q;
    ParquetWriteSpec spec;
    std::vector<std::string> names;
    std::vector<DrakenType> types;

    ParquetChunkSink(std::shared_ptr<ChunkQueue> qq, ParquetWriteSpec s, std::vector<std::string> n,
                     std::vector<DrakenType> t)
        : q(std::move(qq)), spec(std::move(s)), names(std::move(n)), types(std::move(t)) {}

    std::unique_ptr<GlobalSinkState> make_global() override { return std::make_unique<ParquetChunkGlobal>(q); }
    std::unique_ptr<LocalSinkState> make_local(GlobalSinkState&) override {
        return std::make_unique<ParquetChunkLocal>();
    }

    SinkResult sink(const MorselPtr& in, GlobalSinkState& gs, LocalSinkState& ls, ErrCtx& err) override {
        auto& g = static_cast<ParquetChunkGlobal&>(gs);
        auto& l = static_cast<ParquetChunkLocal&>(ls);
        const uint32_t n = in->num_rows();
        if (l.abandoned || n == 0) return SinkResult::CONTINUE;
        try {
            check_schema_(*in);
            const double row_bytes = static_cast<double>(cxx_morsel_nbytes(in.get())) / n;
            l.held.push_back({in, 0, n, row_bytes});
            l.held_rows += n;
            l.held_bytes += row_bytes * n;
            while (!l.abandoned && (l.held_rows >= spec.row_group_rows || l.held_bytes >= spec.row_group_bytes)) {
                write_row_group_(g, l);
            }
        } catch (const std::exception& ex) {
            fail_(g, err, ex.what());
        }
        return SinkResult::CONTINUE;
    }

    void combine(GlobalSinkState& gs, LocalSinkState& ls, ErrCtx& err) override {
        auto& g = static_cast<ParquetChunkGlobal&>(gs);
        auto& l = static_cast<ParquetChunkLocal&>(ls);
        try {
            while (!l.abandoned && l.held_rows > 0) write_row_group_(g, l);
            if (!l.abandoned && l.writer) close_file_(g, l);
        } catch (const std::exception& ex) {
            fail_(g, err, ex.what());
        }
    }

    void finalize(GlobalSinkState& gs, ErrCtx& err) override {
        auto& g = static_cast<ParquetChunkGlobal&>(gs);
        if (g.q->closed()) return;
        try {
            planner::NativeManifest m(names, true, true);
            planner::SketchStaging min_k, histogram, char_class;
            std::vector<std::vector<uint64_t>> k;
            std::vector<std::vector<int64_t>> h, c;
            std::vector<uint32_t> done_files;
            for (auto& f : g.closed) {
                planner::ManifestFile file;
                file.path = f.path;
                file.format = "PARQUET";
                file.record_count = f.rows;
                file.file_size = f.size;
                file.row_group_count = f.row_groups;
                file.uncompressed_size = f.stats->uncompressed_size();
                const size_t row = m.add_file(std::move(file));
                f.stats->write(m, row, k, h, c);
                stage_(min_k, row, k);
                stage_(histogram, row, h);
                stage_(char_class, row, c);
                m.set_vector_row(row, static_cast<uint32_t>(row));
                done_files.push_back(f.file_id);
            }
            const size_t rows = m.file_count();
            m.own_sketches(min_k.build(rows, DRAKEN_UINT64), histogram.build(rows, DRAKEN_INT64),
                           char_class.build(rows, DRAKEN_INT64));
            auto done = std::make_shared<ChunkEvent>();
            done->kind = ChunkEvent::DONE;
            done->bytes = parquet_sink_detail::manifest_parquet(m);
            done->rows = g.rows_out.load();
            done->files = std::move(done_files);
            g.q->put(std::move(done));
        } catch (const std::exception& ex) {
            fail_(g, err, ex.what());
        }
    }

  private:
    static void fail_(ParquetChunkGlobal& g, ErrCtx& err, const std::string& msg) {
        std::lock_guard<std::mutex> lk(g.mtx);
        if (g.err.empty()) g.err = "query_to_parquet: " + msg;
        err.code = 1;
        err.msg = g.err.c_str();
    }

    template <typename T>
    static void stage_(planner::SketchStaging& s, size_t row, const std::vector<std::vector<T>>& slices) {
        auto& out = s.row_of(row, slices.size());
        for (size_t k = 0; k < slices.size(); ++k) out[k] = std::vector<uint64_t>(slices[k].begin(), slices[k].end());
    }

    // The writer's columns are the Exit's: a morsel with other columns is a compile bug.
    void check_schema_(const CxxMorsel& m) const {
        if (m.names != names) throw std::logic_error("a result morsel's columns are not the query's output columns");
        for (size_t i = 0; i < types.size(); ++i) {
            if (!m.columns[i].own) throw std::logic_error("result column '" + names[i] + "' has no owner");
            if (m.columns[i].own->vec.type != types[i]) {
                throw std::logic_error("result column '" + names[i] + "' is not the type the plan declared");
            }
        }
    }

    // Put `e` on the queue; a closed queue (the consumer abandoned) stops this worker.
    void emit_(ParquetChunkLocal& l, std::shared_ptr<ChunkEvent> e) {
        if (!q->put(std::move(e))) l.abandoned = true;
    }

    // Append the writer's released bytes to the file, sending each full chunk.
    void drain_(ParquetChunkLocal& l, std::vector<uint8_t> bytes) {
        l.size += static_cast<int64_t>(bytes.size());
        size_t at = 0;
        while (at < bytes.size() && !l.abandoned) {
            if (l.chunk.capacity() < spec.chunk_bytes) l.chunk.reserve(spec.chunk_bytes);
            const size_t take = std::min<size_t>(bytes.size() - at, spec.chunk_bytes - l.chunk.size());
            l.chunk.insert(l.chunk.end(), bytes.begin() + at, bytes.begin() + at + take);
            at += take;
            if (l.chunk.size() == spec.chunk_bytes) send_chunk_(l);
        }
    }

    void send_chunk_(ParquetChunkLocal& l) {
        auto e = std::make_shared<ChunkEvent>();
        e->kind = ChunkEvent::CHUNK;
        e->file_id = l.file_id;
        e->bytes = std::move(l.chunk);
        l.chunk = std::vector<uint8_t>();
        emit_(l, std::move(e));
    }

    void open_file_(ParquetChunkGlobal& g, ParquetChunkLocal& l) {
        l.file_id = g.next_file.fetch_add(1);
        std::string id = std::to_string(l.file_id);
        if (id.size() < spec.id_width) id.insert(0, spec.id_width - id.size(), '0');
        l.path = spec.path_prefix + id + spec.path_suffix;
        // write_parquet_fast's profile (§2.5): no dictionary, bloom filters,
        // in-file statistics or page index - pruning comes from the manifest
        l.writer = std::make_unique<rugo_pq_write::StreamingParquetWriter>(
            rugo_pq_write::CODEC_ZSTD, rugo_pq_write::PROFILE_FAST, 0, false, 4, false, 0, 0, 0);
        l.stats = std::make_unique<planner::FileStatsAccumulator>(types);
        l.shred = rugo_pq_write::VariantShredState();
        l.rows = l.row_groups = l.size = 0;
        auto e = std::make_shared<ChunkEvent>();
        e->kind = ChunkEvent::FILE_START;
        e->file_id = l.file_id;
        e->path = l.path;
        emit_(l, std::move(e));
    }

    void close_file_(ParquetChunkGlobal& g, ParquetChunkLocal& l) {
        drain_(l, l.writer->finish());
        l.writer.reset();
        if (l.abandoned) return;
        if (!l.chunk.empty()) send_chunk_(l);
        auto e = std::make_shared<ChunkEvent>();
        e->kind = ChunkEvent::FILE_END;
        e->file_id = l.file_id;
        e->rows = l.rows;
        e->size = l.size;
        e->row_groups = l.row_groups;
        e->uncompressed = l.stats->uncompressed_size();
        emit_(l, std::move(e));
        std::lock_guard<std::mutex> lk(g.mtx);
        g.closed.push_back({l.file_id, l.path, l.rows, l.size, l.row_groups, std::move(l.stats)});
    }

    // Take one row group off the front of the held rows: row_group_rows rows, or
    // fewer where the byte cap is reached first (at least one row), as ranges of the
    // held morsels; encode it and fold it into the file's statistics.
    void write_row_group_(ParquetChunkGlobal& g, ParquetChunkLocal& l) {
        if (!l.writer) open_file_(g, l);
        if (l.abandoned) return;
        std::vector<ParquetChunkLocal::Held> ranges;
        uint64_t rows = 0;
        double bytes = 0;
        size_t used = 0;
        while (used < l.held.size() && rows < spec.row_group_rows && bytes < spec.row_group_bytes) {
            ParquetChunkLocal::Held& h = l.held[used];
            uint64_t take = std::min<uint64_t>(h.length, spec.row_group_rows - rows);
            if (h.row_bytes > 0) {
                const double room = static_cast<double>(spec.row_group_bytes) - bytes;
                const uint64_t fit = static_cast<uint64_t>(room / h.row_bytes);
                take = std::min<uint64_t>(take, std::max<uint64_t>(fit, rows == 0 ? 1 : 0));
            }
            if (take == 0) break;
            ranges.push_back({h.m, h.start, static_cast<uint32_t>(take), h.row_bytes});
            rows += take;
            bytes += h.row_bytes * take;
            if (take == h.length) {
                ++used;
            } else {
                h.start += static_cast<uint32_t>(take);
                h.length -= static_cast<uint32_t>(take);
            }
        }
        l.held.erase(l.held.begin(), l.held.begin() + static_cast<std::ptrdiff_t>(used));
        l.held_rows -= rows;
        l.held_bytes = 0;
        for (const auto& h : l.held) l.held_bytes += h.row_bytes * h.length;

        std::vector<rugo_pq_write::RowRange> rr(ranges.size());
        for (size_t i = 0; i < ranges.size(); ++i) {
            for (const CxxColumn& c : ranges[i].m->columns) rr[i].columns.push_back(c.own.get());
            rr[i].start = ranges[i].start;
            rr[i].length = ranges[i].length;
        }
        rugo_pq_write::BuildOptions opt;
        opt.use_dict = false;
        rugo_pq_write::BuiltColumns built;
        rugo_pq_write::build_column_inputs(names, rr, opt, &l.shred, built);
        l.writer->add_row_group(built.cols, rows);

        // statistics: a whole morsel is read where it is; part of one is sliced
        for (const auto& r : ranges) {
            std::vector<const VectorOwner*> owners;
            if (r.start == 0 && r.length == r.m->num_rows()) {
                for (const CxxColumn& c : r.m->columns) owners.push_back(c.own.get());
                l.stats->add_row_group(owners);
                continue;
            }
            CxxMorsel* part = cxx_slice_c(r.m.get(), r.start, r.length);
            if (part == nullptr) throw std::runtime_error("slicing a result morsel for its statistics failed");
            std::unique_ptr<CxxMorsel, void (*)(CxxMorsel*)> hold(part, cxx_morsel_delete);
            for (const CxxColumn& c : part->columns) owners.push_back(c.own.get());
            l.stats->add_row_group(owners);
        }
        l.rows += static_cast<int64_t>(rows);
        l.row_groups += 1;
        g.rows_out += static_cast<int64_t>(rows);
        drain_(l, l.writer->take_pending());
        if (!l.abandoned && static_cast<uint64_t>(l.size) >= spec.file_bytes) close_file_(g, l);
    }
};

}  // namespace opteryx::engine
