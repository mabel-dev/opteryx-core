// Embedding column fill (docs/RAG_EMBEDDING_COLUMN_DESIGN.md §5.2).
//
// A write to a table that declares an embedding column fills `<source>_embedding` for
// every row group: each source text is hashed, looked up in the carry-forward map (the
// vectors of the files the write replaces, keyed by their text), and only the misses are
// embedded, in one call per row group to the registered `draken_embed` kernel. A hit is
// verified byte-for-byte against the text it was stored under, so a hash collision can
// never hand a row another text's vector. NULL or empty text gives a NULL vector, never
// a zero vector (§4.1). A NaN or infinite element from the embedder is a hard error.

#pragma once

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

#include "core/alloc.h"
#include "core/buffers.h"
#include "core/string_slot.h"
#include "ops/kernels/kernel_context.h"
#include "ops/key_id128.h"
#include "ops/vec_result.h"

namespace opteryx_embedding {

typedef VecResult (*embed_fn_t)(void*, const DrakenVector* const*, uint32_t);

inline bool row_valid(const uint8_t* validity, uint32_t i) {
    return validity == nullptr || ((validity[i >> 3] >> (i & 7u)) & 1u);
}

// An fp16 element with an all-ones exponent is NaN or ±Inf.
inline bool fp16_finite(uint16_t h) { return (h & 0x7C00u) != 0x7C00u; }

inline void release(VecResult& r) {
    if (r.data != nullptr) draken_free(r.data);
    if (r.validity != nullptr && !r.validity_embedded) draken_free(r.validity);
    if (r.owns_selection && r.selection != nullptr) draken_free((void*)r.selection);
    if (r.arena != nullptr) draken_free(r.arena);
}

class EmbeddingCarry {
public:
    explicit EmbeddingCarry(uint32_t dims) : dims_(dims) {
        if (dims == 0u || dims > 65535u)
            throw std::invalid_argument("embedding fill: dimension must be 1..65535");
    }

    size_t size() const { return text_len_.size(); }

    // Remember the (text, vector) pairs of a file the write replaces. Rows with a NULL
    // or empty text, or a NULL vector, carry nothing.
    void add_carried(const DrakenVector* text, const DrakenVector* vectors) {
        check_text(text, "carried");
        if (vectors->type != DRAKEN_VECTOR_FP16)
            throw std::invalid_argument("embedding fill: the carried column is not a VECTOR");
        if (vectors->length != text->length)
            throw std::invalid_argument("embedding fill: carried text and vectors differ in length");
        const auto* sa = static_cast<const DrakenStringArena*>(text->data);
        const auto* data = static_cast<const uint16_t*>(vectors->data);
        for (uint32_t i = 0; i < text->length; ++i) {
            if (!row_valid(text->validity, i) || !row_valid(vectors->validity, i)) continue;
            const DrakenStringSlot* slot = &sa->slots[text->selection[i]];
            const uint32_t len = str_length(slot);
            if (len == 0u) continue;
            const uint8_t* bytes = str_data(slot, sa->arena);
            const uint64_t h = ids_.bytes_id(bytes, len).lo;
            if (find(bytes, len, h) != nullptr) continue;
            put(bytes, len, h, data + static_cast<size_t>(vectors->selection[i]) * dims_);
        }
    }

    // Fill `out` (length x dims halves, dense) and `validity` (zeroed bitmap, bit set =
    // valid) for `text`. Returns the number of NULL rows; `embedded` gets the number of
    // distinct texts the embedder was called for.
    uint32_t fill(const DrakenVector* text, uintptr_t embed_fn, uint16_t* out, uint8_t* validity,
                  uint32_t* embedded) {
        check_text(text, "source");
        const auto* sa = static_cast<const DrakenStringArena*>(text->data);
        const uint32_t n = text->length;
        const size_t row_bytes = static_cast<size_t>(dims_) * sizeof(uint16_t);

        // Misses, deduplicated within the batch: one slot per distinct text, and for each
        // row that waits on one, which.
        std::vector<DrakenStringSlot> miss_slots;
        std::unordered_multimap<uint64_t, uint32_t> miss_index;
        std::vector<uint64_t> miss_hash;
        std::vector<std::pair<uint32_t, uint32_t>> waiting;  // (row, miss)
        uint32_t nulls = 0u;

        for (uint32_t i = 0; i < n; ++i) {
            const DrakenStringSlot* slot = &sa->slots[text->selection[i]];
            const uint32_t len = row_valid(text->validity, i) ? str_length(slot) : 0u;
            if (len == 0u) {
                std::memset(out + static_cast<size_t>(i) * dims_, 0, row_bytes);
                ++nulls;
                continue;
            }
            const uint8_t* bytes = str_data(slot, sa->arena);
            const uint64_t h = ids_.bytes_id(bytes, len).lo;
            const uint16_t* carried = find(bytes, len, h);
            if (carried != nullptr) {
                std::memcpy(out + static_cast<size_t>(i) * dims_, carried, row_bytes);
                validity[i >> 3] |= static_cast<uint8_t>(1u << (i & 7u));
                continue;
            }
            uint32_t miss = UINT32_MAX;
            auto range = miss_index.equal_range(h);
            for (auto it = range.first; it != range.second; ++it) {
                const DrakenStringSlot* other = &miss_slots[it->second];
                if (str_length(other) == len &&
                    std::memcmp(str_data(other, sa->arena), bytes, len) == 0) {
                    miss = it->second;
                    break;
                }
            }
            if (miss == UINT32_MAX) {
                miss = static_cast<uint32_t>(miss_slots.size());
                miss_slots.push_back(*slot);
                miss_hash.push_back(h);
                miss_index.emplace(h, miss);
            }
            waiting.emplace_back(i, miss);
        }

        *embedded = static_cast<uint32_t>(miss_slots.size());
        if (miss_slots.empty()) return nulls;

        // The misses as one dense string vector over the SAME arena: the slots are copied,
        // their bytes are not.
        const uint32_t k = static_cast<uint32_t>(miss_slots.size());
        DrakenStringArena misses{};
        misses.slots = miss_slots.data();
        misses.arena = sa->arena;
        misses.length = k;
        misses.arena_used = sa->arena_used;
        misses.arena_cap = sa->arena_cap;
        misses.null_bitmap = nullptr;
        misses.owns_buffers = 0u;
        misses.payloads_elided = 0u;
        misses.type = sa->type;
        std::vector<uint32_t> identity(k);
        for (uint32_t j = 0; j < k; ++j) identity[j] = j;
        DrakenVector miss_vector{};
        miss_vector.data = &misses;
        miss_vector.selection = identity.data();
        miss_vector.data_length = k;
        miss_vector.length = k;
        miss_vector.validity = nullptr;
        miss_vector.type = text->type;
        miss_vector.flags = DRAKEN_SEL_IDENTITY;

        struct vector_dim_ctx ctx{dims_};
        const DrakenVector* args[1] = {&miss_vector};
        VecResult r = reinterpret_cast<embed_fn_t>(embed_fn)(&ctx, args, 1u);
        if (r.data == nullptr)
            throw std::runtime_error(std::string("embedding fill: ") +
                                     (r.error_msg != nullptr ? r.error_msg : "the embedder failed"));
        try {
            if (r.type != DRAKEN_VECTOR_FP16 || r.length != k || r.vec_dimension != dims_)
                throw std::runtime_error(
                    "embedding fill: the embedder returned a result of another shape than asked");
            const auto* vecs = static_cast<const uint16_t*>(r.data);
            for (uint32_t j = 0; j < k; ++j) {
                if (!row_valid(r.validity, j))
                    throw std::runtime_error("embedding fill: the embedder returned NULL for a text");
                const uint16_t* v = vecs + static_cast<size_t>(r.selection[j]) * dims_;
                for (uint32_t d = 0; d < dims_; ++d)
                    if (!fp16_finite(v[d]))
                        throw std::runtime_error(
                            "embedding fill: the embedder returned a NaN or infinite element");
                const DrakenStringSlot* slot = &miss_slots[j];
                put(str_data(slot, sa->arena), str_length(slot), miss_hash[j], v);
            }
            for (const auto& w : waiting) {
                const uint16_t* v = vecs + static_cast<size_t>(r.selection[w.second]) * dims_;
                std::memcpy(out + static_cast<size_t>(w.first) * dims_, v, row_bytes);
                validity[w.first >> 3] |= static_cast<uint8_t>(1u << (w.first & 7u));
            }
        } catch (...) {
            release(r);
            throw;
        }
        release(r);
        return nulls;
    }

private:
    static void check_text(const DrakenVector* text, const char* what) {
        if (text->type != DRAKEN_VARCHAR && text->type != DRAKEN_NVARCHAR)
            throw std::invalid_argument(std::string("embedding fill: the ") + what +
                                        " column is not text");
        if (static_cast<const DrakenStringArena*>(text->data)->payloads_elided)
            throw std::invalid_argument(std::string("embedding fill: the ") + what +
                                        " column's text was never read");
    }

    const uint16_t* find(const uint8_t* bytes, uint32_t len, uint64_t h) const {
        auto range = index_.equal_range(h);
        for (auto it = range.first; it != range.second; ++it) {
            const uint32_t e = it->second;
            if (text_len_[e] == len && std::memcmp(texts_.data() + text_off_[e], bytes, len) == 0)
                return vectors_.data() + static_cast<size_t>(e) * dims_;
        }
        return nullptr;
    }

    void put(const uint8_t* bytes, uint32_t len, uint64_t h, const uint16_t* vec) {
        const uint32_t e = static_cast<uint32_t>(text_len_.size());
        text_off_.push_back(texts_.size());
        text_len_.push_back(len);
        texts_.append(reinterpret_cast<const char*>(bytes), len);
        vectors_.insert(vectors_.end(), vec, vec + dims_);
        index_.emplace(h, e);
    }

    uint32_t dims_;
    draken::ops::KeyId128Ctx ids_;   // Gryponyx: the map never outlives the process
    std::unordered_multimap<uint64_t, uint32_t> index_;
    std::vector<size_t> text_off_;
    std::vector<uint32_t> text_len_;
    std::string texts_;
    std::vector<uint16_t> vectors_;
};

}  // namespace opteryx_embedding
