// The element domain of an ARRAY vector, and the folds over it — see
// element_domain.h and docs/ARRAY_LAMBDA_DESIGN.md §7.
#include "element_domain.h"

#include <cstdint>
#include <cstring>
#include <exception>
#include <memory>
#include <new>
#include <stdexcept>
#include <vector>

#include "core/alloc.h"
#include "core/draken_capi.h"             // draken_vecresult_discard_c
#include "core/lazy_region.h"             // draken_lz_narrow
#include "core/vector_alloc.h"            // draken_identity_sel / draken_zero_sel
#include "core/vector_owner_ops.h"        // concat_owners, vecresult_logical_type
#include "ops/kernels/error_handling.h"   // draken_error_sentinel[_fmt]

using draken::owner_ops::concat_owners;
using draken::owner_ops::vecresult_logical_type;

namespace {

// The most elements one run of the body sees (§7.6): the engine's measured best
// morsel size (config DEFAULT_ROWS_PER_ROW_GROUP). A row with more elements than
// this is a chunk of its own; rows are never split.
constexpr uint32_t kChunkElements = 65536u;

inline bool bit_set(const uint8_t* bits, uint32_t i) noexcept {
    return ((bits[i >> 3] >> (i & 7u)) & 1u) != 0u;
}

inline bool row_valid(const DrakenVector* v, uint32_t i) noexcept {
    return v->validity == nullptr || bit_set(v->validity, i);
}

// A predicate body's result for element j: 1 TRUE, 0 FALSE, -1 NULL. An untyped
// NULL body comes back as a DRAKEN_NULL vector: every element NULL.
inline int pred_at(const DrakenVector* r, uint32_t j) noexcept {
    if (r->type == DRAKEN_NULL || !row_valid(r, j)) return -1;
    return bit_set(static_cast<const uint8_t*>(r->data), r->selection[j]) ? 1 : 0;
}

// Destroys a frame arena on every exit.
struct ArenaGuard {
    DrakenFrameArena* a = nullptr;
    explicit ArenaGuard(DrakenFrameArena* p) : a(p) {}
    ArenaGuard(const ArenaGuard&) = delete;
    ArenaGuard& operator=(const ArenaGuard&) = delete;
    ~ArenaGuard() { draken_frame_arena_destroy(a); }
};

// Frees a draken_malloc'd buffer on every exit that does not release it.
struct Owned {
    void* p = nullptr;
    Owned() = default;
    Owned(const Owned&) = delete;
    Owned& operator=(const Owned&) = delete;
    ~Owned() { draken_free(p); }
    void* release() noexcept { void* q = p; p = nullptr; return q; }
};

// A body failure, carried out of the chunk loop to the extern "C" edge.
struct BodyError {
    VecResult r;
};

template <typename T>
T* arena_array(DrakenFrameArena* arena, size_t n) {
    T* p = static_cast<T*>(draken_frame_arena_alloc(arena, (n > 0 ? n : 1) * sizeof(T)));
    if (p == nullptr) throw std::bad_alloc();
    return p;
}

int32_t* malloc_offsets(uint32_t n, Owned& owner) {
    owner.p = draken_malloc((static_cast<size_t>(n) + 1u) * sizeof(int32_t));
    if (owner.p == nullptr) throw std::bad_alloc();
    return static_cast<int32_t*>(owner.p);
}

uint8_t* malloc_bits(uint32_t n, int fill, Owned& owner) {
    const size_t vb = (static_cast<size_t>(n) + 7u) >> 3;
    owner.p = draken_malloc(vb > 0 ? vb : 1);
    if (owner.p == nullptr) throw std::bad_alloc();
    std::memset(owner.p, fill, vb > 0 ? vb : 1);
    return static_cast<uint8_t*>(owner.p);
}

// A view of `src` over the element domain: row j is row rows[j] of `src`. `data`
// stays the source's; the selection codes and validity are the view's own. A
// constant source with no validity stays constant (§7.2): no codes to gather.
DrakenVector element_view(const DrakenVector* src, const uint32_t* rows, uint32_t m,
                          DrakenFrameArena* arena) {
    DrakenVector v = *src;
    v.length = m;
    v.flags = 0;   // "don't know": the selection is no longer the source's
    if (draken_is_constant(src) && src->validity == nullptr) {
        v.selection = draken_zero_sel(m);
        return v;
    }
    uint32_t* sel = arena_array<uint32_t>(arena, m);
    for (uint32_t j = 0; j < m; ++j) sel[j] = src->selection[rows[j]];
    v.selection = sel;
    if (src->validity != nullptr) {
        const size_t vb = (static_cast<size_t>(m) + 7u) >> 3;
        uint8_t* val = arena_array<uint8_t>(arena, vb);
        std::memset(val, 0, vb > 0 ? vb : 1);
        for (uint32_t j = 0; j < m; ++j)
            if (row_valid(src, rows[j])) val[j >> 3] |= static_cast<uint8_t>(1u << (j & 7u));
        v.validity = val;
    }
    return v;
}

// Hands a freshly built owner's buffers to a VecResult (the inverse of
// vecresult_to_owner) — the form an ARRAY result's child takes (vec_result.h).
VecResult owner_to_vecresult(VectorOwner& o, uint8_t ts_unit, uint8_t dec_precision,
                             uint8_t dec_scale) {
    if (o.data_source || o.arena_source || o.child_owner)
        throw std::logic_error("the element vector borrows a buffer it cannot hand on");
    VecResult r{};
    r.data = o.data_buf.release();
    r.validity = o.vec.validity;
    r.validity_embedded = (o.vec.validity != nullptr && !o.validity_buf) ? 1u : 0u;
    o.validity_buf.release();
    r.owns_selection = static_cast<bool>(o.codes_buf);
    r.selection = o.vec.selection;
    o.codes_buf.release();
    r.arena = o.arena_buf.release();
    r.data_length = o.vec.data_length;
    r.length = o.vec.length;
    r.type = o.vec.type;
    r.flags = o.vec.flags;
    r.ts_unit = ts_unit;
    r.dec_precision = dec_precision;
    r.dec_scale = dec_scale;
    return r;
}

// A dense n-row result with identity selection; adopts `data` and `validity`.
VecResult dense_result(Owned& data, Owned& validity, uint32_t n, DrakenType type) {
    VecResult out{};
    out.data = data.release();
    out.validity = static_cast<uint8_t*>(validity.release());
    out.selection = draken_identity_sel(n);
    out.owns_selection = false;
    out.data_length = n;
    out.length = n;
    out.type = type;
    out.flags = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return out;
}

// The ARRAY result: `offsets` (n+1), `array`'s validity, and `child` (adopted, so it
// is discarded if this fails).
VecResult array_result(const DrakenVector* array, Owned& offsets, VecResult child) {
    std::unique_ptr<VecResult, void (*)(VecResult*)> heap_child(
        new VecResult(child), [](VecResult* c) { draken_vecresult_discard_c(c); });
    Owned validity;
    if (array->validity != nullptr) {
        uint8_t* v = malloc_bits(array->length, 0, validity);
        std::memcpy(v, array->validity, (static_cast<size_t>(array->length) + 7u) >> 3);
    }
    VecResult out = dense_result(offsets, validity, array->length, DRAKEN_ARRAY);
    out.child = heap_child.release();
    return out;
}

// The element domain of `array` and its chunks. offsets[i] is the domain index of
// row i's first element (a NULL row has none); offsets[n] is the element count.
// Chunks are row ranges [chunk_start[c], chunk_start[c+1]).
struct Domain {
    const DrakenVector* array = nullptr;
    const int32_t* o = nullptr;   // the array's own offsets, read through its selection
    Owned offsets_buf;
    int32_t* offsets = nullptr;
    std::vector<uint32_t> chunk_start;

    explicit Domain(const DrakenVector* a) : array(a) {
        const uint32_t n = a->length;
        o = static_cast<const int32_t*>(a->data);
        offsets = malloc_offsets(n, offsets_buf);
        offsets[0] = 0;
        // Always at least one chunk, so an all-empty input still runs the body once
        // (TRANSFORM's child is then typed, and empty).
        chunk_start.assign(1u, 0u);
        uint64_t m = 0;
        uint64_t in_chunk = 0;
        for (uint32_t i = 0; i < n; ++i) {
            uint64_t len = 0;
            if (row_valid(a, i)) {
                const uint32_t s = a->selection[i];
                len = static_cast<uint64_t>(o[s + 1] - o[s]);
            }
            if (in_chunk > 0 && in_chunk + len > kChunkElements) {
                chunk_start.push_back(i);
                in_chunk = 0;
            }
            in_chunk += len;
            m += len;
            if (m > static_cast<uint64_t>(INT32_MAX))
                throw std::length_error("more than 2^31 elements in one morsel");
            offsets[i + 1] = static_cast<int32_t>(m);
        }
        chunk_start.push_back(n);
    }
};

// Runs the body over each chunk of the domain and hands the chunk to `fold` as
// fold(r0, r1, elem, result, arena): rows [r0, r1); elem[j], the index in `elements`
// of the chunk's element j; `result`, the body's result over the chunk (row i's
// elements are [offsets[i] - offsets[r0], offsets[i+1] - offsets[r0]) of it). `fold`
// keeps the arena if `result` must outlive the call; otherwise the chunk's memory is
// released before the next chunk runs.
template <typename Fold>
void run_chunks(const Domain& d, const DrakenVector* elements,
                const DrakenVector* const* captures, uint32_t ncaptures,
                draken_ed_body_fn body_fn, void* body, Fold&& fold) {
    const DrakenVector* array = d.array;
    std::vector<DrakenVector> columns(1u + ncaptures);
    for (size_t c = 0; c + 1u < d.chunk_start.size(); ++c) {
        const uint32_t r0 = d.chunk_start[c];
        const uint32_t r1 = d.chunk_start[c + 1u];
        const uint32_t m = static_cast<uint32_t>(d.offsets[r1] - d.offsets[r0]);
        DrakenFrameArena* raw = draken_frame_arena_create();
        if (raw == nullptr) throw std::bad_alloc();
        auto arena = std::make_unique<ArenaGuard>(raw);

        uint32_t* elem = arena_array<uint32_t>(raw, m);
        uint32_t* row_of = arena_array<uint32_t>(raw, m);
        uint32_t j = 0;
        for (uint32_t i = r0; i < r1; ++i) {
            if (!row_valid(array, i)) continue;
            const uint32_t s = array->selection[i];
            for (int32_t e = d.o[s]; e < d.o[s + 1]; ++e) {
                elem[j] = static_cast<uint32_t>(e);
                row_of[j] = i;
                ++j;
            }
        }
        columns[0] = element_view(elements, elem, m, raw);
        for (uint32_t k = 0; k < ncaptures; ++k)
            columns[1u + k] = element_view(captures[k], row_of, m, raw);

        const DrakenVector* r = nullptr;
        const char* err_msg = nullptr;
        int data_error = 0;
        const int rc = body_fn(body, columns.data(), 1u + ncaptures, m, raw,
                               &r, &err_msg, &data_error);
        if (rc != 0) {
            if (err_msg == nullptr)
                throw BodyError{draken_error_sentinel_fmt("the LAMBDA body failed (rc %d)", rc)};
            VecResult e{};   // err_msg is the failing kernel's own message: pass it on
            e.data = nullptr;
            e.type = DRAKEN_NULL;
            e.error_msg = err_msg;
            e.data_error = static_cast<uint8_t>(data_error != 0);
            throw BodyError{e};
        }
        if (r == nullptr || r->length != m)
            throw std::logic_error("the LAMBDA body returned the wrong length");
        fold(r0, r1, static_cast<const uint32_t*>(elem), r, std::move(arena));
    }
}

// The extern "C" edge: every exception becomes an error VecResult naming `fn`.
template <typename Run>
VecResult guarded(const char* fn, const DrakenVector* array, const DrakenVector* elements,
                  Run&& run) {
    if (array == nullptr || elements == nullptr || array->type != DRAKEN_ARRAY)
        return draken_error_sentinel_fmt("%s: the first argument is not an ARRAY", fn);
    try {
        return run();
    } catch (const BodyError& e) {
        return e.r;
    } catch (const std::exception& e) {
        return draken_error_sentinel_fmt("%s: %s", fn, e.what());
    } catch (...) {
        return draken_error_sentinel_fmt("%s: unknown error", fn);
    }
}

}  // namespace

extern "C" VecResult draken_ed_transform(
    const DrakenVector* array, const DrakenVector* elements,
    const DrakenVector* const* captures, uint32_t ncaptures,
    uint8_t ts_unit, uint8_t dec_precision, uint8_t dec_scale,
    draken_ed_body_fn body_fn, void* body) {
    return guarded("TRANSFORM", array, elements, [&]() -> VecResult {
        Domain d(array);
        // Each chunk's result is a view into its own arena, which must live until
        // the concat below has copied it out.
        VecResult desc{};
        desc.ts_unit = ts_unit;
        desc.dec_precision = dec_precision;
        desc.dec_scale = dec_scale;
        std::vector<std::unique_ptr<ArenaGuard>> arenas;
        std::vector<VectorOwner> parts;
        parts.reserve(d.chunk_start.size());
        run_chunks(d, elements, captures, ncaptures, body_fn, body,
                   [&](uint32_t, uint32_t, const uint32_t*, const DrakenVector* r,
                       std::unique_ptr<ArenaGuard> arena) {
            desc.type = r->type;
            // A borrowing view: no owned buffers, so the part frees nothing.
            parts.emplace_back(*r, OwnedBuffer<void>(nullptr), OwnedBuffer<uint8_t>(nullptr));
            parts.back().logical_type = vecresult_logical_type(desc);
            arenas.push_back(std::move(arena));
        });
        std::vector<const VectorOwner*> part_ptrs;
        part_ptrs.reserve(parts.size());
        for (const VectorOwner& p : parts) part_ptrs.push_back(&p);
        VectorOwner joined = concat_owners(part_ptrs, "TRANSFORM result");
        return array_result(array, d.offsets_buf,
                            owner_to_vecresult(joined, ts_unit, dec_precision, dec_scale));
    });
}

extern "C" VecResult draken_ed_filter(
    const DrakenVector* array, const DrakenVector* elements,
    const DrakenVector* const* captures, uint32_t ncaptures,
    uint8_t ts_unit, uint8_t dec_precision, uint8_t dec_scale,
    draken_ed_body_fn body_fn, void* body) {
    return guarded("FILTER", array, elements, [&]() -> VecResult {
        Domain d(array);
        Owned offsets_buf;
        int32_t* out_offsets = malloc_offsets(array->length, offsets_buf);
        out_offsets[0] = 0;
        std::vector<uint32_t> kept;   // indices in `elements` of the kept elements
        run_chunks(d, elements, captures, ncaptures, body_fn, body,
                   [&](uint32_t r0, uint32_t r1, const uint32_t* elem, const DrakenVector* r,
                       std::unique_ptr<ArenaGuard>) {
            for (uint32_t i = r0; i < r1; ++i) {
                const uint32_t j1 = static_cast<uint32_t>(d.offsets[i + 1] - d.offsets[r0]);
                for (uint32_t j = static_cast<uint32_t>(d.offsets[i] - d.offsets[r0]); j < j1; ++j)
                    if (pred_at(r, j) == 1) kept.push_back(elem[j]);
                out_offsets[i + 1] = static_cast<int32_t>(kept.size());
            }
        });
        VecResult child = draken_lz_narrow(elements, kept.data(), static_cast<uint32_t>(kept.size()));
        if (child.error_msg != nullptr) return child;
        child.ts_unit = ts_unit;
        child.dec_precision = dec_precision;
        child.dec_scale = dec_scale;
        return array_result(array, offsets_buf, child);
    });
}

extern "C" VecResult draken_ed_match(
    const DrakenVector* array, const DrakenVector* elements,
    const DrakenVector* const* captures, uint32_t ncaptures,
    int all, draken_ed_body_fn body_fn, void* body) {
    return guarded(all ? "ALL_MATCH" : "ANY_MATCH", array, elements, [&]() -> VecResult {
        Domain d(array);
        const uint32_t n = array->length;
        // ANY: TRUE decides a row, else any NULL makes it NULL, else FALSE.
        // ALL: FALSE decides a row, else any NULL makes it NULL, else TRUE.
        const int decides = all ? 0 : 1;
        Owned data_buf, validity_buf;
        uint8_t* data = malloc_bits(n, 0, data_buf);
        uint8_t* validity = malloc_bits(n, 0, validity_buf);
        bool any_null = false;
        run_chunks(d, elements, captures, ncaptures, body_fn, body,
                   [&](uint32_t r0, uint32_t r1, const uint32_t*, const DrakenVector* r,
                       std::unique_ptr<ArenaGuard>) {
            for (uint32_t i = r0; i < r1; ++i) {
                if (!row_valid(array, i)) { any_null = true; continue; }
                const uint32_t j1 = static_cast<uint32_t>(d.offsets[i + 1] - d.offsets[r0]);
                int value = decides ^ 1;   // the empty row's answer
                for (uint32_t j = static_cast<uint32_t>(d.offsets[i] - d.offsets[r0]); j < j1; ++j) {
                    const int p = pred_at(r, j);
                    if (p == decides) { value = decides; break; }
                    if (p < 0) value = -1;
                }
                if (value < 0) { any_null = true; continue; }
                validity[i >> 3] |= static_cast<uint8_t>(1u << (i & 7u));
                if (value == 1) data[i >> 3] |= static_cast<uint8_t>(1u << (i & 7u));
            }
        });
        if (!any_null) draken_free(validity_buf.release());
        return dense_result(data_buf, validity_buf, n, DRAKEN_BOOL);
    });
}
