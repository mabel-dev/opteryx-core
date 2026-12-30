// UTF-8 decoding, character classes and NFC, shared by the Qwen3 tokenizer (qwen3_tokenizer.cpp)
// and the text-index word splitter (word_splitter.hpp). Changing any of it changes the tokenizer's
// ids: tests/embeddings/test_qwen3_tokenizer.py holds it to the reference.
#pragma once

#include "qwen3_tokenizer_tables.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace unicode_text {

constexpr uint32_t kInvalid = 0xFFFFFFFFu;  // a byte that is not valid UTF-8

// ---------------------------------------------------------------------------------------------
// Character classes
// ---------------------------------------------------------------------------------------------

template <std::size_t N>
bool in_ranges(const qwen3_tables::CodeRange (&table)[N], uint32_t cp) {
    std::size_t lo = 0, hi = N;
    while (lo < hi) {
        const std::size_t mid = (lo + hi) / 2;
        if (cp < table[mid].lo) hi = mid;
        else if (cp > table[mid].hi) lo = mid + 1;
        else return true;
    }
    return false;
}

enum Class : uint8_t { kOther = 0, kLetter = 1, kNumber = 2, kSpace = 3, kNewline = 4 };

inline Class classify(uint32_t cp) {
    if (cp == kInvalid) return kOther;
    if (cp < 0x80) {
        if ((cp | 0x20) >= 'a' && (cp | 0x20) <= 'z') return kLetter;
        if (cp >= '0' && cp <= '9') return kNumber;
        if (cp == '\r' || cp == '\n') return kNewline;
        if (cp == ' ' || (cp >= 0x09 && cp <= 0x0D)) return kSpace;
        return kOther;
    }
    if (in_ranges(qwen3_tables::kLetters, cp)) return kLetter;
    if (in_ranges(qwen3_tables::kNumbers, cp)) return kNumber;
    if (in_ranges(qwen3_tables::kWhiteSpace, cp)) return kSpace;
    return kOther;
}

inline bool is_whitespace(Class c) { return c == kSpace || c == kNewline; }

// ---------------------------------------------------------------------------------------------
// UTF-8
// ---------------------------------------------------------------------------------------------

// Decodes one code point at s[i]; advances i. An invalid sequence yields kInvalid for ONE byte.
inline uint32_t decode(std::string_view s, std::size_t& i) {
    const auto b0 = static_cast<unsigned char>(s[i]);
    if (b0 < 0x80) { ++i; return b0; }
    int len;
    uint32_t cp;
    uint32_t min;
    if ((b0 & 0xE0) == 0xC0) { len = 2; cp = b0 & 0x1F; min = 0x80; }
    else if ((b0 & 0xF0) == 0xE0) { len = 3; cp = b0 & 0x0F; min = 0x800; }
    else if ((b0 & 0xF8) == 0xF0) { len = 4; cp = b0 & 0x07; min = 0x10000; }
    else { ++i; return kInvalid; }
    if (i + len > s.size()) { ++i; return kInvalid; }
    for (int k = 1; k < len; ++k) {
        const auto b = static_cast<unsigned char>(s[i + k]);
        if ((b & 0xC0) != 0x80) { ++i; return kInvalid; }
        cp = (cp << 6) | (b & 0x3F);
    }
    if (cp < min || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) { ++i; return kInvalid; }
    i += len;
    return cp;
}

inline void encode_utf8(uint32_t cp, std::string& out) {
    if (cp < 0x80) out.push_back(static_cast<char>(cp));
    else if (cp < 0x800) {
        out.push_back(static_cast<char>(0xC0 | (cp >> 6)));
        out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
    } else if (cp < 0x10000) {
        out.push_back(static_cast<char>(0xE0 | (cp >> 12)));
        out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
    } else {
        out.push_back(static_cast<char>(0xF0 | (cp >> 18)));
        out.push_back(static_cast<char>(0x80 | ((cp >> 12) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
    }
}

// ---------------------------------------------------------------------------------------------
// NFC (UAX #15): full canonical decomposition, canonical ordering, canonical composition.
// ---------------------------------------------------------------------------------------------

constexpr uint32_t kSBase = 0xAC00, kLBase = 0x1100, kVBase = 0x1161, kTBase = 0x11A7;
constexpr uint32_t kLCount = 19, kVCount = 21, kTCount = 28, kNCount = kVCount * kTCount;
constexpr uint32_t kSCount = kLCount * kNCount;

inline uint8_t combining_class(uint32_t cp) {
    if (cp == kInvalid) return 0;
    const auto* first = std::begin(qwen3_tables::kCombiningClass);
    const auto* last = std::end(qwen3_tables::kCombiningClass);
    const auto* it = std::lower_bound(first, last, cp, [](const auto& e, uint32_t v) { return e.cp < v; });
    return (it != last && it->cp == cp) ? it->ccc : 0;
}

inline void decompose(uint32_t cp, std::vector<uint32_t>& out) {
    if (cp != kInvalid && cp >= kSBase && cp < kSBase + kSCount) {
        const uint32_t s = cp - kSBase;
        out.push_back(kLBase + s / kNCount);
        out.push_back(kVBase + (s % kNCount) / kTCount);
        if (s % kTCount) out.push_back(kTBase + s % kTCount);
        return;
    }
    const auto* first = std::begin(qwen3_tables::kDecompositions);
    const auto* last = std::end(qwen3_tables::kDecompositions);
    const auto* it = std::lower_bound(first, last, cp, [](const auto& e, uint32_t v) { return e.cp < v; });
    if (it != last && it->cp == cp) {
        out.insert(out.end(), qwen3_tables::kDecompositionPool + it->offset,
                   qwen3_tables::kDecompositionPool + it->offset + it->length);
        return;
    }
    out.push_back(cp);
}

inline uint32_t compose(uint32_t a, uint32_t b) {
    if (a == kInvalid || b == kInvalid) return 0;
    if (a >= kLBase && a < kLBase + kLCount && b >= kVBase && b < kVBase + kVCount)
        return kSBase + ((a - kLBase) * kVCount + (b - kVBase)) * kTCount;
    if (a >= kSBase && a < kSBase + kSCount && (a - kSBase) % kTCount == 0 && b > kTBase && b < kTBase + kTCount)
        return a + (b - kTBase);
    const auto* first = std::begin(qwen3_tables::kCompositions);
    const auto* last = std::end(qwen3_tables::kCompositions);
    const auto* it = std::lower_bound(first, last, std::make_pair(a, b), [](const auto& e, const std::pair<uint32_t, uint32_t>& v) {
        return e.first < v.first || (e.first == v.first && e.second < v.second);
    });
    return (it != last && it->first == a && it->second == b) ? it->composite : 0;
}

// `raw` normalised to NFC into `out`. Invalid bytes pass through unchanged as blocking starters.
inline void nfc(std::string_view raw, std::string& out) {
    std::vector<uint32_t> cps;
    std::vector<unsigned char> invalid_bytes;  // in order, one per kInvalid in cps
    cps.reserve(raw.size());
    for (std::size_t i = 0; i < raw.size();) {
        const std::size_t at = i;
        const uint32_t cp = decode(raw, i);
        if (cp == kInvalid) invalid_bytes.push_back(static_cast<unsigned char>(raw[at]));
        decompose(cp, cps);
    }
    // Canonical ordering: a stable sort of each run of non-starters by combining class.
    for (std::size_t i = 0; i < cps.size();) {
        if (combining_class(cps[i]) == 0) { ++i; continue; }
        std::size_t j = i;
        while (j < cps.size() && combining_class(cps[j]) != 0) ++j;
        std::stable_sort(cps.begin() + static_cast<std::ptrdiff_t>(i), cps.begin() + static_cast<std::ptrdiff_t>(j),
                         [](uint32_t x, uint32_t y) { return combining_class(x) < combining_class(y); });
        i = j;
    }
    // Canonical composition.
    std::size_t starter = std::numeric_limits<std::size_t>::max();
    uint8_t last_ccc = 0;
    std::size_t kept = 0;
    for (std::size_t i = 0; i < cps.size(); ++i) {
        const uint32_t cp = cps[i];
        const uint8_t ccc = combining_class(cp);
        if (starter != std::numeric_limits<std::size_t>::max()) {
            // Blocked when an intervening character has ccc 0 or ccc >= this one.
            const bool adjacent = (kept == starter + 1);
            if (adjacent || (last_ccc != 0 && last_ccc < ccc)) {
                if (const uint32_t c = compose(cps[starter], cp)) {
                    cps[starter] = c;
                    continue;
                }
            }
        }
        if (ccc == 0) starter = kept;
        last_ccc = ccc;
        cps[kept++] = cp;
    }
    cps.resize(kept);
    std::size_t next_invalid = 0;
    for (const uint32_t cp : cps) {
        if (cp == kInvalid) out.push_back(static_cast<char>(invalid_bytes[next_invalid++]));
        else encode_utf8(cp, out);
    }
}

inline bool is_ascii(std::string_view s) {
    for (const char c : s)
        if (static_cast<unsigned char>(c) >= 0x80) return false;
    return true;
}

}  // namespace unicode_text
