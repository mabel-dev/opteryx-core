#pragma once
// draken/interop/draken_to_arrow.h
//
// Export a DrakenVector to the Arrow C Data Interface (ArrowSchema + ArrowArray).
//
// Usage from Python/Cython:
//   ArrowArray  arr;
//   ArrowSchema schema;
//   if (draken_export_to_arrow(dv, unit, &arr, &schema))
//       pa.Array._import_from_c(<uintptr_t>&arr, <uintptr_t>&schema)
//   else
//       // fall back to to_pylist()
//
// Supported types (dense identity selection):
//   INT8/16/32/64, UINT32 (incl. IPv4 → uint32), FLOAT32/64, DATE32,
//   TIMESTAMP64 (in the caller-supplied unit), BOOL, UUID (→ fixed_size_binary(16)),
//   VARCHAR/NVARCHAR/VARIANT (→ utf8), VARBINARY (→ binary), INTERVAL, NULL
//
// Dict-encoded and constant vectors return false — caller falls back.
// TIME32/TIME64 return false — units not recoverable at this level.
// DECIMAL, DECIMAL128, ARRAY, FP16 return false — this format has no way to
// carry precision/scale (they live on the LogicalType descriptor, not the
// DrakenVector, §11/§14): the caller's fallback reads the declared descriptor
// off the Python-side Vector instead (build_arrow_type_for in
// draken/vectors/vector.pyx). DECIMAL used to be "supported" here as a
// bare unscaled int64 — silently wrong for every caller except the one
// (Morsel.hash-style raw access) that wanted the unscaled payload on purpose;
// to_arrow() is not that caller.
//
// A value Arrow's layout cannot hold (string payload past int32 offsets, INTERVAL
// past int32 months / int64 ns) throws std::overflow_error, never wraps.
//
// Non-identity permutations (data_length == length, DRAKEN_SEL_IDENTITY not set)
// are gathered into a fresh buffer before export.
//
// Memory model: all buffers stored in ArrowArray are heap-allocated copies of
// the Draken data.  The release callback frees them.  This avoids coupling the
// Arrow array lifetime to the DrakenVector lifetime.

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <stdexcept>

#include "interop/arrow_c_data_interface.h"
#include "core/buffers.h"
#include "core/string_slot.h"
#include "logical_type.h"

// ---------------------------------------------------------------------------
// Private release state — stored in ArrowArray.private_data
// ---------------------------------------------------------------------------

struct DrakenArrowPrivate {
    void* owned[3];  // up to 3 owned heap allocations (validity, offsets/data, string-data)
};

static void draken_array_release(struct ArrowArray* arr) {
    if (!arr->release) return;
    if (arr->private_data) {
        auto* p = static_cast<DrakenArrowPrivate*>(arr->private_data);
        for (int i = 0; i < 3; ++i)
            std::free(p->owned[i]);
        std::free(p);
        arr->private_data = nullptr;
    }
    if (arr->buffers) {
        std::free(const_cast<void**>(arr->buffers));
        arr->buffers = nullptr;
    }
    arr->release = nullptr;
}

static void draken_schema_release(struct ArrowSchema* schema) {
    // All format strings are compile-time literals — nothing to free.
    schema->release = nullptr;
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

static inline DrakenArrowPrivate* init_array(struct ArrowArray* arr,
                                              int64_t length,
                                              int64_t null_count,
                                              int n_buffers) {
    std::memset(arr, 0, sizeof(*arr));
    arr->length     = length;
    arr->null_count = null_count;
    arr->n_buffers  = n_buffers;
    arr->release    = draken_array_release;
    arr->buffers    = static_cast<const void**>(
        std::calloc(static_cast<size_t>(n_buffers), sizeof(void*)));
    if (!arr->buffers) throw std::bad_alloc();
    arr->private_data = std::calloc(1, sizeof(DrakenArrowPrivate));
    if (!arr->private_data) { std::free(const_cast<void**>(arr->buffers)); throw std::bad_alloc(); }
    return static_cast<DrakenArrowPrivate*>(arr->private_data);
}

static inline void init_schema(struct ArrowSchema* schema, const char* format) {
    std::memset(schema, 0, sizeof(*schema));
    schema->format  = format;
    schema->name    = "";
    schema->flags   = ARROW_FLAG_NULLABLE;
    schema->release = draken_schema_release;
}

// Copy src into a new malloc buffer; store in priv->owned[slot] and return it.
static inline void* own_copy(DrakenArrowPrivate* priv, int slot,
                              const void* src, size_t bytes) {
    priv->owned[slot] = std::malloc(bytes > 0 ? bytes : 1);
    if (!priv->owned[slot]) throw std::bad_alloc();
    if (bytes > 0) std::memcpy(priv->owned[slot], src, bytes);
    return priv->owned[slot];
}

// Gather selected rows from a fixed-width data array into a fresh buffer.
// Used when selection is not identity (permutation case).
static inline void* gather_fixed(DrakenArrowPrivate* priv, int slot,
                                  const void* data, const uint32_t* sel,
                                  uint32_t n, size_t itemsize) {
    const size_t bytes = static_cast<size_t>(n) * itemsize;
    priv->owned[slot]  = std::malloc(bytes > 0 ? bytes : 1);
    if (!priv->owned[slot]) throw std::bad_alloc();
    auto* dst = static_cast<uint8_t*>(priv->owned[slot]);
    auto* src = static_cast<const uint8_t*>(data);
    for (uint32_t i = 0; i < n; ++i)
        std::memcpy(dst + i * itemsize, src + sel[i] * itemsize, itemsize);
    return priv->owned[slot];
}

static inline int64_t count_nulls(const uint8_t* validity, uint32_t n) {
    if (!validity) return 0;
    int64_t valid = 0;
    const uint32_t full_bytes = n / 8;
    for (uint32_t i = 0; i < full_bytes; ++i)
        valid += __builtin_popcount(validity[i]);
    if (n % 8) {
        uint8_t last = validity[full_bytes] & static_cast<uint8_t>((1u << (n % 8)) - 1u);
        valid += __builtin_popcount(last);
    }
    return static_cast<int64_t>(n) - valid;
}

// Build Arrow variable-length string buffers (int32 offsets + payload bytes)
// by walking German string slots.  Writes into priv->owned[1] and priv->owned[2].
static bool build_string_buffers(const DrakenVector* dv,
                                  DrakenArrowPrivate* priv,
                                  struct ArrowArray* arr) {
    const auto* sa = static_cast<const DrakenStringArena*>(dv->data);
    if (!sa) return false;

    const uint32_t n = dv->length;

    // Pass 1: total payload bytes.
    size_t total = 0;
    for (uint32_t i = 0; i < n; ++i)
        total += str_length(&sa->slots[dv->selection[i]]);
    if (total > static_cast<size_t>(INT32_MAX)) {
        draken_array_release(arr);
        throw std::overflow_error("to_arrow: string column exceeds 2 GiB, the limit of Arrow's int32 offsets");
    }

    // Allocate.
    const size_t off_bytes = static_cast<size_t>(n + 1) * sizeof(int32_t);
    priv->owned[1] = std::malloc(off_bytes);
    if (!priv->owned[1]) return false;
    priv->owned[2] = std::malloc(total > 0 ? total : 1);
    if (!priv->owned[2]) return false;

    auto* offsets = static_cast<int32_t*>(priv->owned[1]);
    auto* payload = static_cast<uint8_t*>(priv->owned[2]);

    // Pass 2: fill.
    int32_t off = 0;
    for (uint32_t i = 0; i < n; ++i) {
        offsets[i] = off;
        const uint32_t si   = dv->selection[i];
        const uint32_t slen = str_length(&sa->slots[si]);
        if (slen > 0) {
            const uint8_t* src = str_data(&sa->slots[si], sa->arena);
            std::memcpy(payload + off, src, slen);
            off += static_cast<int32_t>(slen);
        }
    }
    offsets[n] = off;

    arr->buffers[1] = priv->owned[1];
    arr->buffers[2] = priv->owned[2];
    return true;
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

// Export dv to ArrowSchema + ArrowArray via the Arrow C Data Interface.
// `ts_unit` is the vector's logical-type unit; read only for TIMESTAMP64.
// Returns true on success; false if the type is not supported.
// On success, both out_schema and out_array are initialised and the caller
// should pass their addresses to pa.Array._import_from_c() — PyArrow then
// owns the structs and will call the release callbacks when done.
static bool draken_export_to_arrow(const DrakenVector* dv,
                                    TimestampUnit       ts_unit,
                                    struct ArrowArray*  out_array,
                                    struct ArrowSchema* out_schema) {
    if (!dv) return false;

    const uint32_t   n    = dv->length;
    const DrakenType dt   = dv->type;
    const bool is_dict    = draken_is_dict(dv);
    const bool is_const   = draken_is_constant(dv) && n > 1;
    const bool is_identity = (dv->flags & DRAKEN_SEL_IDENTITY) != 0;

    // Dict and constant: fall back to Python path.
    if (is_dict || is_const) return false;

    // NULL
    if (dt == DRAKEN_NULL) {
        init_schema(out_schema, "n");
        auto* priv = init_array(out_array, n, n, 0);
        (void)priv;
        return true;
    }

    const int64_t null_count = count_nulls(dv->validity, n);

    // Determine format string and itemsize for fixed-width types.
    const char* fmt   = nullptr;
    size_t      isize = 0;

    switch (dt) {
        case DRAKEN_INT8:        fmt = "c";    isize = 1; break;
        case DRAKEN_INT16:       fmt = "s";    isize = 2; break;
        case DRAKEN_INT32:       fmt = "i";    isize = 4; break;
        case DRAKEN_INT64:       fmt = "l";    isize = 8; break;
        // UINT32 also carries IPv4 (descriptor only): the raw value IS the address.
        case DRAKEN_UINT32:      fmt = "I";    isize = 4; break;
        case DRAKEN_FLOAT32:     fmt = "f";    isize = 4; break;
        case DRAKEN_FLOAT64:     fmt = "g";    isize = 8; break;
        case DRAKEN_DATE32:      fmt = "tdD";  isize = 4; break;
        case DRAKEN_TIMESTAMP64:
            switch (ts_unit) {
                case TimestampUnit::SECONDS:      fmt = "tss:"; break;
                case TimestampUnit::MILLISECONDS: fmt = "tsm:"; break;
                case TimestampUnit::MICROSECONDS: fmt = "tsu:"; break;
                case TimestampUnit::NANOSECONDS:  fmt = "tsn:"; break;
            }
            isize = 8;
            break;
        case DRAKEN_BOOL:        fmt = "b";    isize = 0; break;  // bit-packed special case
        // RFC network byte order — the arrow.uuid storage layout; the caller wraps it.
        case DRAKEN_UUID:        fmt = "w:16"; isize = 16; break;
        default: break;
    }

    // Fixed-width (including BOOL)
    if (fmt) {
        init_schema(out_schema, fmt);
        auto* priv = init_array(out_array, n, null_count, 2);

        // Buffer 0: validity bitmap copy (nullptr if all valid)
        if (dv->validity)
            out_array->buffers[0] = own_copy(priv, 0, dv->validity, (n + 7) / 8);

        // Buffer 1: data — copy directly if identity, gather if permutation.
        if (dt == DRAKEN_BOOL && is_identity) {
            // 1-bit packed: data covers ceil(n/8) bytes.
            out_array->buffers[1] = own_copy(priv, 1, dv->data, (n + 7) / 8);
        } else if (dt == DRAKEN_BOOL) {
            // Permutation: bit i of the output is bit selection[i] of the data.
            auto* bits = static_cast<uint8_t*>(std::calloc((n + 7) / 8 + 1, 1));
            if (!bits) throw std::bad_alloc();
            priv->owned[1] = bits;
            const auto* src = static_cast<const uint8_t*>(dv->data);
            for (uint32_t i = 0; i < n; ++i) {
                const uint32_t si = dv->selection[i];
                bits[i >> 3] |= static_cast<uint8_t>(((src[si >> 3] >> (si & 7)) & 1u) << (i & 7));
            }
            out_array->buffers[1] = bits;
        } else if (is_identity) {
            out_array->buffers[1] = own_copy(priv, 1, dv->data,
                                             static_cast<size_t>(n) * isize);
        } else {
            out_array->buffers[1] = gather_fixed(priv, 1, dv->data,
                                                 dv->selection, n, isize);
        }
        return true;
    }

    // String / binary
    if (dt == DRAKEN_VARCHAR || dt == DRAKEN_NVARCHAR || dt == DRAKEN_VARIANT) {
        init_schema(out_schema, "u");  // utf8, int32 offsets
        auto* priv = init_array(out_array, n, null_count, 3);
        if (dv->validity)
            out_array->buffers[0] = own_copy(priv, 0, dv->validity, (n + 7) / 8);
        return build_string_buffers(dv, priv, out_array);
    }
    if (dt == DRAKEN_VARBINARY) {
        init_schema(out_schema, "z");  // binary, int32 offsets
        auto* priv = init_array(out_array, n, null_count, 3);
        if (dv->validity)
            out_array->buffers[0] = own_copy(priv, 0, dv->validity, (n + 7) / 8);
        return build_string_buffers(dv, priv, out_array);
    }

    // INTERVAL: Draken [months:int64][us:int64] → Arrow month_day_nano [months:int32][days:int32][ns:int64]
    if (dt == DRAKEN_INTERVAL) {
        init_schema(out_schema, "tin");  // month_day_nano
        auto* priv = init_array(out_array, n, null_count, 2);
        if (dv->validity)
            out_array->buffers[0] = own_copy(priv, 0, dv->validity, (n + 7) / 8);

        const size_t buf_bytes = static_cast<size_t>(n) * 16;
        priv->owned[1] = std::malloc(buf_bytes > 0 ? buf_bytes : 1);
        if (!priv->owned[1]) return false;

        const auto* src = static_cast<const int64_t*>(dv->data);
        auto*       dst = static_cast<uint8_t*>(priv->owned[1]);
        for (uint32_t i = 0; i < n; ++i) {
            const uint32_t si = dv->selection[i];
            const bool valid = !dv->validity || ((dv->validity[i >> 3] >> (i & 7)) & 1u);
            const int64_t months = valid ? src[si * 2] : 0;
            const int64_t us     = valid ? src[si * 2 + 1] : 0;
            int64_t ns;
            if (months < INT32_MIN || months > INT32_MAX || __builtin_mul_overflow(us, int64_t{1000}, &ns)) {
                draken_array_release(out_array);
                throw std::overflow_error("to_arrow: INTERVAL value does not fit Arrow's month_day_nano");
            }
            *reinterpret_cast<int32_t*>(dst + i * 16)     = static_cast<int32_t>(months);
            *reinterpret_cast<int32_t*>(dst + i * 16 + 4) = 0;
            *reinterpret_cast<int64_t*>(dst + i * 16 + 8) = ns;
        }
        out_array->buffers[1] = priv->owned[1];
        return true;
    }

    // DECIMAL, DECIMAL128, TIME32, TIME64, ARRAY, FP16 — not supported here.
    return false;
}
