#pragma once
// Unicode simple-casefold matching for NVARCHAR (UTF-8) haystacks — the ci
// (ILIKE) counterpart to draken_glob::like_match, which is ASCII/byte-only
// (glob_match.h) and is explicitly not valid on non-ASCII UTF-8: folded
// codepoints do not preserve byte offsets 1:1, so byte-position comparison
// is wrong, not just slow, once the codepoint range goes non-ASCII.
//
// Lowercase comes from core/unicode_lowercase.h, NOT from the vendored utf8.h:
// utf8lwrcodepoint leaves about 1,000 capitals alone and gets 8 Cyrillic ones
// wrong. Only utf8.h's decoder and encoder are used. Iteration here is
// length-bounded, NOT NUL-terminated: utf8codepoint() never scans for a NUL, so
// no scratch-buffer copy is needed — callers pass the arena slice directly.

#include <cstddef>
#include <cstdint>

#include "core/unicode_lowercase.h"
#include "ops/kernels/glob_match.h"  // draken_glob::ascii_lower
#include "utf8.h"

namespace draken_utf8ci {

// The NVARCHAR fold: Unicode lowercase, except that no letter folds into ASCII.
// That leaves U+0130 (to i) and U+212A, the Kelvin sign (to k), matching only
// themselves (user's decision, 2026-12-30): the parquet page search answers an
// all-ASCII needle with an ASCII fold on bytes, which would miss them
// (docs/PARQUET_PAGE_SEARCH_CI_DESIGN.md §2).
inline constexpr int32_t fold(int32_t cp) {
    const uint32_t lower = draken_unicode::lowercase(static_cast<uint32_t>(cp));
    return (lower < 0x80 && cp >= 0x80) ? cp : static_cast<int32_t>(lower);
}

// Decode the codepoint at *p (caller guarantees p < end), fold it to
// lowercase, and advance p past it. Returns the folded codepoint.
inline int32_t next_folded(const uint8_t*& p, const uint8_t* end) {
    (void)end;  // bound already checked by every call site
    if (*p < 0x80) return draken_glob::ascii_lower(*p++);
    utf8_int32_t cp;
    p = reinterpret_cast<const uint8_t*>(
        utf8codepoint(reinterpret_cast<const utf8_int8_t*>(p), &cp));
    return fold(cp);
}

// Step back to the start of the codepoint immediately preceding `p`.
// Never steps at or before `lo`.
inline const uint8_t* prev_start(const uint8_t* p, const uint8_t* lo) {
    do { --p; } while (p > lo && (*p & 0xC0) == 0x80);
    return p;
}

// The most bytes `n` bytes of UTF-8 can fold to: no letter grows by more than
// 2 bytes -> 3 (U+023A and U+023E do).
inline size_t max_folded(size_t n) { return n + n / 2; }

// Fold UTF-8 `src` into `dst`, which must hold max_folded(n) bytes and not
// overlap `src`. Returns the folded length: a letter's lowercase can take more
// or fewer bytes than the letter.
//
// This is the SINGLE Unicode fold used on BOTH sides of the LIKE-ANY split: the
// plan-time compiler (opteryx.compiled.vector_ops.compile_like_any) folds each
// needle with it before bucketing/AC construction, and draken_like_any folds each
// subject with it at match time, so the automaton alphabet and the subject bytes
// are identical. VARCHAR and VARBINARY fold with draken_glob::ascii_lower instead,
// also on both sides.
inline size_t casefold(const uint8_t* src, size_t n, uint8_t* dst) {
    const uint8_t* s = src;
    const uint8_t* end = src + n;
    uint8_t* d = dst;
    while (s < end) {
        if (*s < 0x80) { *d++ = draken_glob::ascii_lower(*s++); continue; }
        const size_t avail = static_cast<size_t>(end - s);
        const size_t w = utf8codepointcalcsize(reinterpret_cast<const utf8_int8_t*>(s));
        if (w > avail) {
            // Truncated/malformed multibyte tail — never decode past the buffer;
            // copy the remaining bytes verbatim. (NVARCHAR subjects are validated
            // so this only guards malformed needle-literal bytes.)
            while (s < end) *d++ = *s++;
            break;
        }
        utf8_int32_t cp;
        utf8codepoint(reinterpret_cast<const utf8_int8_t*>(s), &cp);  // full cp in buffer
        const utf8_int32_t lo = fold(cp);
        if (lo == cp) {
            for (size_t k = 0; k < w; ++k) *d++ = s[k];
        } else {
            d = reinterpret_cast<uint8_t*>(
                utf8catcodepoint(reinterpret_cast<utf8_int8_t*>(d), lo, 4));
        }
        s += w;
    }
    return static_cast<size_t>(d - dst);
}

// Unicode-casefolded substring search (LIKE '%needle%' → InStr rewrite).
inline bool contains(const uint8_t* hay, uint32_t hlen,
                     const uint8_t* ndl, uint32_t nlen) {
    if (nlen == 0) return true;
    if (nlen > max_folded(hlen)) return false;
    const uint8_t* hend = hay + hlen;
    const uint8_t* nend = ndl + nlen;
    for (const uint8_t* s = hay; s < hend; ) {
        const uint8_t* hp = s;
        const uint8_t* np = ndl;
        bool match = true;
        while (np < nend) {
            if (hp >= hend) { match = false; break; }
            const int32_t hc = next_folded(hp, hend);
            const int32_t nc = next_folded(np, nend);
            if (hc != nc) { match = false; break; }
        }
        if (match) return true;
        next_folded(s, hend);  // advance the scan by one haystack codepoint
    }
    return false;
}

// Unicode-casefolded prefix test (ILIKE 'needle%' → _CI_STARTS_WITH).
inline bool starts_with(const uint8_t* hay, uint32_t hlen,
                        const uint8_t* ndl, uint32_t nlen) {
    if (nlen > max_folded(hlen)) return false;
    const uint8_t* hp = hay;
    const uint8_t* hend = hay + hlen;
    const uint8_t* np = ndl;
    const uint8_t* nend = ndl + nlen;
    while (np < nend) {
        if (hp >= hend) return false;
        const int32_t hc = next_folded(hp, hend);
        const int32_t nc = next_folded(np, nend);
        if (hc != nc) return false;
    }
    return true;
}

// Unicode-casefolded suffix test (ILIKE '%needle' → _CI_ENDS_WITH).
inline bool ends_with(const uint8_t* hay, uint32_t hlen,
                      const uint8_t* ndl, uint32_t nlen) {
    if (nlen > max_folded(hlen)) return false;
    const uint8_t* nend = ndl + nlen;
    // Walk back from hend by exactly as many codepoints as ndl has, to find
    // the candidate suffix start (folding never changes codepoint count).
    const uint8_t* base = hay + hlen;
    {
        const uint8_t* np = ndl;
        while (np < nend) {
            if (base <= hay) return false;
            base = prev_start(base, hay);
            utf8_int32_t cp;
            np = reinterpret_cast<const uint8_t*>(
                utf8codepoint(reinterpret_cast<const utf8_int8_t*>(np), &cp));
        }
    }
    const uint8_t* hp = base;
    const uint8_t* hend = hay + hlen;
    const uint8_t* np = ndl;
    while (np < nend) {
        const int32_t hc = next_folded(hp, hend);
        const int32_t nc = next_folded(np, nend);
        if (hc != nc) return false;
    }
    return true;
}

// Unicode-casefolded glob match — '%' (any run) only, same backtracking
// shape as draken_glob::like_match but codepoint-compared. Callers must
// reject '_' against NVARCHAR before calling this (one BYTE is not one
// CODEPOINT — see draken_like's existing pre-check; unchanged by this file).
inline bool like_match(const uint8_t* s, uint32_t sn,
                       const uint8_t* p, uint32_t pn) {
    const uint8_t* send = s + sn;
    const uint8_t* pend = p + pn;
    const uint8_t* sp = s;
    const uint8_t* pp = p;
    const uint8_t* star_pp = nullptr;
    const uint8_t* star_sp = nullptr;
    while (sp < send) {
        if (pp < pend && *pp == '%') {
            ++pp;
            star_pp = pp;
            star_sp = sp;
            continue;
        }
        if (pp < pend) {
            const uint8_t* sp2 = sp;
            const uint8_t* pp2 = pp;
            const int32_t sc = next_folded(sp2, send);
            const int32_t pc = next_folded(pp2, pend);
            if (sc == pc) { sp = sp2; pp = pp2; continue; }
        }
        if (star_pp != nullptr) {
            pp = star_pp;
            const uint8_t* ssp = star_sp;
            next_folded(ssp, send);
            star_sp = ssp;
            sp = star_sp;
            continue;
        }
        return false;
    }
    while (pp < pend && *pp == '%') ++pp;
    return pp == pend;
}

}  // namespace draken_utf8ci
