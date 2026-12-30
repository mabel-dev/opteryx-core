// Text index fill: the words of a text column, one list of terms per row, as
// src/cpp/word_splitter.hpp splits them. A NULL text has a NULL list; a text with no words
// has an empty one, so a NULL beside a text means the row was never indexed.

#pragma once

#include <cstdint>
#include <cstring>
#include <new>
#include <stdexcept>
#include <string_view>

#include "core/alloc.h"
#include "core/buffers.h"
#include "core/string_slot.h"
#include "../../../src/cpp/word_splitter.hpp"

namespace opteryx_text_index {

// A draken_malloc'd array that grows by doubling, for buffers a Vector will own.
template <typename T>
struct GrowingBuffer {
    T* data = nullptr;
    size_t size = 0;
    size_t capacity = 0;

    GrowingBuffer() = default;
    GrowingBuffer(const GrowingBuffer&) = delete;
    GrowingBuffer& operator=(const GrowingBuffer&) = delete;
    ~GrowingBuffer() { draken_free(data); }

    T* extend(size_t n) {
        if (size + n > capacity) {
            size_t grown = capacity == 0 ? 1024 : capacity * 2;
            while (grown < size + n) grown *= 2;
            T* moved = static_cast<T*>(draken_realloc(data, grown * sizeof(T)));
            if (moved == nullptr) throw std::bad_alloc();
            data = moved;
            capacity = grown;
        }
        T* at = data + size;
        size += n;
        return at;
    }

    T* release() {
        T* owned = data;
        data = nullptr;
        size = capacity = 0;
        return owned;
    }
};

struct TermLists {
    GrowingBuffer<int32_t> offsets;
    GrowingBuffer<DrakenStringSlot> slots;
    GrowingBuffer<uint8_t> arena;
    GrowingBuffer<uint8_t> validity;  // empty when no row is NULL

    void fill(const DrakenVector* text) {
        if (text->type != DRAKEN_VARCHAR && text->type != DRAKEN_NVARCHAR)
            throw std::invalid_argument("text index fill: the source column is not text");
        const auto* source = static_cast<const DrakenStringArena*>(text->data);
        if (source->payloads_elided)
            throw std::invalid_argument("text index fill: the source column's text was never read");

        const uint32_t rows = text->length;
        int32_t* offset = offsets.extend(static_cast<size_t>(rows) + 1);
        offset[0] = 0;
        if (text->validity != nullptr) {
            const size_t bytes = (static_cast<size_t>(rows) + 7) >> 3;
            const size_t padded = (bytes + 7) & ~static_cast<size_t>(7);
            std::memset(validity.extend(padded), 0, padded);
            std::memcpy(validity.data, text->validity, bytes);
        }
        word_splitter::WordSplitter splitter;
        for (uint32_t row = 0; row < rows; ++row) {
            if (text->validity == nullptr || ((text->validity[row >> 3] >> (row & 7u)) & 1u)) {
                const DrakenStringSlot* slot = &source->slots[text->selection[row]];
                splitter.split({reinterpret_cast<const char*>(str_data(slot, source->arena)), str_length(slot)},
                               [&](std::string_view term) { add(term); });
                if (slots.size > INT32_MAX)
                    throw std::length_error("text index fill: more than 2^31 words in one row group");
            }
            offset[row + 1] = static_cast<int32_t>(slots.size);
        }
    }

private:
    void add(std::string_view term) {
        const auto* bytes = reinterpret_cast<const uint8_t*>(term.data());
        const uint32_t length = static_cast<uint32_t>(term.size());
        const size_t at = arena.size;
        if (length > STR_INLINE_MAX) {
            if (at + length > UINT32_MAX)
                throw std::length_error("text index fill: more than 4 GB of long words in one row group");
            std::memcpy(arena.extend(length), bytes, length);
        }
        draken_build_string_slot(slots.extend(1), bytes, length, static_cast<uint32_t>(at));
    }
};

}  // namespace opteryx_text_index
