#pragma once
// Boolean LIKE/RLIKE matcher over a compiled SIMD op-program (blob version 2).
//
// This is the op-program counterpart to the scalar byte-transition-table DFA
// in table_walk.h. Where table_walk.h does one table[state*256+byte] L1 load PER
// BYTE, this walks a decoded program of at most 8 ops and does O(segments)
// scans instead of O(bytes) scalar lookups. A pattern like `un%believable`
// decodes to LIT("un") + SUFFIX("believable"); `a%b%c` to LIT("a") +
// SEARCH("b") + SUFFIX("c").
//
// Two stages: decode() parses the (per-morsel constant) blob
// ONCE into a LikeProgram stack struct; match() then walks that decoded struct
// per row with zero blob re-parsing. Each SEARCH is a substring scan: on NEON
// a two-byte (first+last) anchored 16-wide compare for literals of 2+ bytes
// (see search_neon), otherwise memchr the first byte and memcmp the rest — the
// same shape as fk_contains_hit. Both have near-zero fixed cost, so short
// haystacks don't pay SIMD-dispatch setup: measured to beat both the scalar
// glob and the transition-table DFA on short AND long real columns
// (single-byte segments — the common `%x%y%` shape — are just the rem==0 case). The anchored-prefix LIT is hoisted out of the op
// loop with an 8-byte masked word compare so the "doesn't start with the
// prefix" fast-reject is as tight as glob's.
//
// The op-program only expresses the DECOMPOSABLE subset (anchored fixed prefix
// + %-separated floating literals + optional anchored suffix). tyran's compiler
// (compile.cpp) leaves anything outside it to the transition-table DFA
// (table_walk.h) — no pattern loses coverage.
//
// Correctness rests on the standard greedy two-star result: for
//   [prefix] % s1 % s2 % ... % sk % [suffix]
// with unbounded `%` gaps, matching == anchor the prefix at the start, anchor
// the suffix at the true END (a suffix compare, NOT a forward search — the
// naive "find s_k then require end" would reject "…believable…believable"),
// and greedily leftmost-search the middle literals. Each middle SEARCH is
// bounded to exclude the reserved suffix tail (tail_reserve), so a middle
// literal can never be matched inside the suffix's region.
//
// SQL LIKE `%` is dotall (matches newline) — the substring search is byte-exact
// for it. RLIKE `.*` is non-dotall: LFLAG_LINE_DRIVER runs the program once per
// newline-free window (match_rlike).
//
// Blob format (little-endian):
//   u8  version (=2)
//   u8  op_count (1..8)
//   u16 tail_reserve (bytes reserved at end for a terminal SUFFIX; else 0)
//   op_count ops, each:
//     u8 op_type
//     LMOP_LIT / LMOP_SEARCH / LMOP_SEARCH_NONL / LMOP_SUFFIX: u32 len, len bytes
//     LMOP_SKIP: u32 n
//     LMOP_END / LMOP_ACCEPT / LMOP_TAIL_NO_NEWLINE: (no payload)
//
// match() returns 1/0 for match/no-match; decode() returns 1/0 for ok/malformed
// (a malformed blob is compiler/kernel drift, since the blob is entirely
// plan-time-produced — the caller fails loud rather than guessing).

#include <cstdint>
#include <cstddef>
#include <cstring>

#if defined(__ARM_NEON) || defined(__ARM_NEON__)
#include <arm_neon.h>
#define TYRAN_LITERAL_PROGRAM_NEON 1
#elif defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace tyran::literal_program {

enum LikeOp : uint8_t {
    LMOP_LIT = 1,      // anchored literal at cursor
    LMOP_SKIP = 2,     // advance n bytes (`_` run, or `.`/`.+` fixed skip)
    LMOP_SEARCH = 3,   // gap + literal: forward substring search (within window)
    LMOP_SUFFIX = 5,   // trailing literal anchored at window end: compare at end (terminal)
    LMOP_END = 6,      // require cursor == window end (terminal)
    LMOP_ACCEPT = 7,   // accept remainder (terminal)
    LMOP_TAIL_NO_NEWLINE = 8,  // RLIKE trailing `.*$` (non-dotall, nothing after
                               // the last gap): accept iff [cursor, end) has no
                               // '\n' (terminal). One memchr, no forward search.
};

// Program flags (blob header byte 2). The anchor bits and line-driver bit are
// consumed only by the RLIKE line-window driver; LIKE blobs set flags == 0 and
// run the plain whole-string path (their own anchoring rides in the ops:
// LIT-prefix / SUFFIX / END).
enum LikeFlag : uint8_t {
    LFLAG_ANCHOR_START = 1,  // RLIKE `^`: segment 0 pinned to text start (line 0)
    LFLAG_ANCHOR_END = 2,    // RLIKE `$`: last segment pinned to text end (last line)
    LFLAG_LINE_DRIVER = 4,   // RLIKE non-dotall `.*`/`.+` gaps: match per newline-free window
};

struct Op {
    uint8_t type;
    uint32_t len;         // LIT/SEARCH/SUFFIX byte length, or SKIP count
    const uint8_t* lit;   // points into the blob (LIT/SEARCH/SUFFIX only)
    // For LIT literals <= 8 bytes: the literal packed into a uint64 (native-
    // endian, zero-padded) plus a byte mask, so the anchored compare is a
    // single masked register op instead of an out-of-line memcmp (tyran's step
    // tier does the same). Valid only when len <= 8.
    uint64_t packed;
    uint64_t mask;
};

struct LikeProgram {
    Op ops[8];
    uint8_t op_count;
    uint8_t flags;          // LikeFlag bits (RLIKE anchoring + line driver)
    uint32_t tail_reserve;
    // Anchored prefix hoist: when ops[0] is a LIT it is the anchored-at-start
    // literal, and for the (very common) rows that don't start with it the
    // whole match rejects on the first bytes. Hoisting that literal out of the
    // op loop makes the reject path as tight as glob's — one field load + a
    // masked word compare — instead of paying the loop/struct-index overhead
    // first. prefix_len == 0 means "no anchored-LIT prefix; run from op 0".
    uint32_t prefix_len;
    uint64_t prefix_packed;
    uint64_t prefix_mask;   // 0 when prefix_len > 8 (memcmp path)
    const uint8_t* prefix_lit;
    uint8_t first_op;       // index of the first op the loop runs (1 if hoisted)
    bool contains;          // one SEARCH and nothing else: match() goes straight to it
};

// First occurrence of lit[0..len) starting at any position in [bp, limit), or
// nullptr. `limit` is one past the last candidate START, so the bytes read are
// [bp, limit + len - 1) and never beyond the subject.
//
// Baseline: memchr the first byte, memcmp the rest. Fine for len == 1, but the
// first byte of a literal is often a common one ('u', 'a' in prose), so each
// row pays for many short memchr calls that each end in a failed memcmp.
inline const uint8_t* search_memchr(const uint8_t* bp, const uint8_t* limit,
                                    const uint8_t* lit, uint32_t len) {
    const uint32_t rem = len - 1;
    const uint8_t first = lit[0];
    while (bp < limit) {
        const void* hit = std::memchr(bp, first, static_cast<size_t>(limit - bp));
        if (hit == nullptr) return nullptr;
        const uint8_t* h = static_cast<const uint8_t*>(hit);
        if (rem == 0 || std::memcmp(h + 1, lit + 1, rem) == 0) return h;
        bp = h + 1;
    }
    return nullptr;
}

#ifdef TYRAN_LITERAL_PROGRAM_NEON
// Two-byte anchor (len >= 2): 16 candidate starts per step, kept only where
// BOTH the first and the last byte of the literal line up, so a candidate needs
// two coincident byte matches instead of one before the memcmp of the middle.
// One row of the `%a%b%` chain is typically 30-100 bytes, so the vector loop is
// 2-6 iterations; there is no SIMD-dispatch setup to amortise. A literal of
// exactly 2 bytes is fully decided by the two anchors, so it skips the memcmp.
//
// Measured against the memchr baseline on TPC-H o_comment (48 B average,
// single thread, Apple M-series): 1.8x on `%unusual%accounts%`. libc memmem was
// slower than the baseline, and anchoring on a per-literal "rarest byte" won on
// some patterns and lost on others, so it is not used.
inline uint64_t nibble_mask(uint8x16_t eq) {
    // 0xFF/0x00 lanes -> 4 bits per lane, so ctz(mask) >> 2 is the lane index.
    return vget_lane_u64(vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(eq), 4)), 0);
}

inline const uint8_t* search_neon(const uint8_t* bp, const uint8_t* limit,
                                  const uint8_t* lit, uint32_t len) {
    const uint32_t last = len - 1;
    const uint32_t mid = len - 2;
    const uint8x16_t vfirst = vdupq_n_u8(lit[0]);
    const uint8x16_t vlast = vdupq_n_u8(lit[last]);

    // Block at `i` reads [i, i + 16) and [i + last, i + last + 16); with
    // i + 16 <= limit the furthest byte is limit + len - 2, inside the subject.
    auto scan_block = [&](const uint8_t* i) -> const uint8_t* {
        uint64_t bits = nibble_mask(vandq_u8(vceqq_u8(vld1q_u8(i), vfirst),
                                             vceqq_u8(vld1q_u8(i + last), vlast)));
        while (bits != 0) {
            const int lane = __builtin_ctzll(bits) >> 2;
            if (mid == 0 || std::memcmp(i + lane + 1, lit + 1, mid) == 0) return i + lane;
            bits &= ~(static_cast<uint64_t>(0xF) << (lane * 4));
        }
        return nullptr;
    };

    const uint8_t* i = bp;
    while (i + 16 <= limit) {
        if (const uint8_t* hit = scan_block(i)) return hit;
        i += 16;
    }
    if (i == limit) return nullptr;
    // Fewer than 16 candidate starts left. If the window had at least 16 in
    // total, re-test the last 16 (an overlap: the earlier starts were already
    // rejected, so they cannot match now). Otherwise the window is tiny.
    if (limit - bp >= 16) return scan_block(limit - 16);
    for (; i < limit; ++i) {
        if (i[0] == lit[0] && i[last] == lit[last] &&
            (mid == 0 || std::memcmp(i + 1, lit + 1, mid) == 0)) {
            return i;
        }
    }
    return nullptr;
}
#endif

inline const uint8_t* search_literal(const uint8_t* bp, const uint8_t* limit,
                                     const uint8_t* lit, uint32_t len) {
#ifdef TYRAN_LITERAL_PROGRAM_NEON
    if (len >= 2) return search_neon(bp, limit, lit, len);
#endif
    return search_memchr(bp, limit, lit, len);
}

// The bit that separates a lower-case letter from its upper case; 0 for other bytes,
// so (x | case_bit(l)) == l is an ASCII case-insensitive compare with `l`.
inline uint8_t case_bit(uint8_t l) { return l >= 'a' && l <= 'z' ? 0x20 : 0; }

inline bool equal_folded(const uint8_t* s, const uint8_t* lit, uint32_t len) {
    for (uint32_t k = 0; k < len; ++k)
        if ((s[k] | case_bit(lit[k])) != lit[k]) return false;
    return true;
}

// search_literal, ASCII case-insensitive, for a lower-case literal of len >= 1: 16
// starts at a time where the first and the last byte line up, as search_neon.
inline const uint8_t* search_folded(const uint8_t* bp, const uint8_t* limit,
                                    const uint8_t* lit, uint32_t len) {
    const uint32_t last = len - 1;
#if defined(__ARM_NEON) || defined(__ARM_NEON__)
    const uint8x16_t first_byte = vdupq_n_u8(lit[0]), first_bit = vdupq_n_u8(case_bit(lit[0]));
    const uint8x16_t last_byte = vdupq_n_u8(lit[last]), last_bit = vdupq_n_u8(case_bit(lit[last]));
    const auto scan_block = [&](const uint8_t* i) -> const uint8_t* {
        const uint8x16_t eq = vandq_u8(vceqq_u8(vorrq_u8(vld1q_u8(i), first_bit), first_byte),
                                       vceqq_u8(vorrq_u8(vld1q_u8(i + last), last_bit), last_byte));
        uint64_t bits = vget_lane_u64(
            vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(eq), 4)), 0);
        while (bits != 0) {
            const int lane = __builtin_ctzll(bits) >> 2;
            if (equal_folded(i + lane, lit, len)) return i + lane;
            bits &= ~(uint64_t{0xF} << (lane * 4));
        }
        return nullptr;
    };
#elif defined(__SSE2__)
    const __m128i first_byte = _mm_set1_epi8(static_cast<char>(lit[0]));
    const __m128i first_bit = _mm_set1_epi8(static_cast<char>(case_bit(lit[0])));
    const __m128i last_byte = _mm_set1_epi8(static_cast<char>(lit[last]));
    const __m128i last_bit = _mm_set1_epi8(static_cast<char>(case_bit(lit[last])));
    const auto scan_block = [&](const uint8_t* i) -> const uint8_t* {
        const __m128i a = _mm_loadu_si128(reinterpret_cast<const __m128i*>(i));
        const __m128i b = _mm_loadu_si128(reinterpret_cast<const __m128i*>(i + last));
        uint32_t bits = static_cast<uint32_t>(_mm_movemask_epi8(
            _mm_and_si128(_mm_cmpeq_epi8(_mm_or_si128(a, first_bit), first_byte),
                          _mm_cmpeq_epi8(_mm_or_si128(b, last_bit), last_byte))));
        for (; bits != 0; bits &= bits - 1) {
            const int lane = __builtin_ctz(bits);
            if (equal_folded(i + lane, lit, len)) return i + lane;
        }
        return nullptr;
    };
#endif
#if defined(__ARM_NEON) || defined(__ARM_NEON__) || defined(__SSE2__)
    if (limit - bp >= 16) {
        const uint8_t* i = bp;
        for (; i + 16 <= limit; i += 16)
            if (const uint8_t* hit = scan_block(i)) return hit;
        // The last 16 starts again, those already rejected included.
        return i == limit ? nullptr : scan_block(limit - 16);
    }
#endif
    for (const uint8_t* i = bp; i < limit; ++i)
        if (equal_folded(i, lit, len)) return i;
    return nullptr;
}

inline uint32_t read_u32(const uint8_t* p) {
    return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
           (static_cast<uint32_t>(p[2]) << 16) | (static_cast<uint32_t>(p[3]) << 24);
}

// Parse the constant blob once into `prog`. Returns 1 on success, 0 if the blob
// is malformed for this executor (bad version, truncation, unknown op, or an
// op count outside 1..8).
// Blob header (6 bytes): u8 version(=2), u8 op_count, u8 flags, u8 pad,
// u16 tail_reserve, then the ops.
inline int decode(const uint8_t* blob, size_t blob_len, LikeProgram* prog) {
    if (blob_len < 6) return 0;
    if (blob[0] != 2) return 0;
    const uint8_t op_count = blob[1];
    if (op_count == 0 || op_count > 8) return 0;
    prog->op_count = op_count;
    prog->flags = blob[2];
    prog->tail_reserve =
        static_cast<uint32_t>(blob[4]) | (static_cast<uint32_t>(blob[5]) << 8);

    const uint8_t* p = blob + 6;
    const uint8_t* bend = blob + blob_len;
    for (uint8_t i = 0; i < op_count; ++i) {
        if (p >= bend) return 0;
        const uint8_t op = *p++;
        Op& o = prog->ops[i];
        o.type = op;
        o.len = 0;
        o.lit = nullptr;
        o.packed = 0;
        o.mask = 0;
        if (op == LMOP_LIT || op == LMOP_SEARCH || op == LMOP_SUFFIX) {
            if (bend - p < 4) return 0;
            const uint32_t len = read_u32(p); p += 4;
            if (len == 0) return 0;
            if (static_cast<size_t>(bend - p) < len) return 0;
            o.len = len;
            o.lit = p;
            if (op == LMOP_LIT && len <= 8) {
                std::memcpy(&o.packed, p, len);
                o.mask = (len == 8) ? ~static_cast<uint64_t>(0)
                                    : ((static_cast<uint64_t>(1) << (8 * len)) - 1);
            }
            p += len;
        } else if (op == LMOP_SKIP) {
            if (bend - p < 4) return 0;
            o.len = read_u32(p); p += 4;
        } else if (op == LMOP_END || op == LMOP_ACCEPT || op == LMOP_TAIL_NO_NEWLINE) {
            // no payload
        } else {
            // LMOP_SEARCH_NONL (RLIKE, phase 2) and anything unknown.
            return 0;
        }
    }
    if (p != bend) return 0;

    // Hoist an anchored-LIT prefix (ops[0]) for a tight fast-reject path.
    prog->prefix_len = 0;
    prog->prefix_packed = 0;
    prog->prefix_mask = 0;
    prog->prefix_lit = nullptr;
    prog->first_op = 0;
    if (op_count >= 1 && prog->ops[0].type == LMOP_LIT) {
        prog->prefix_len = prog->ops[0].len;
        prog->prefix_packed = prog->ops[0].packed;
        prog->prefix_mask = prog->ops[0].mask;
        prog->prefix_lit = prog->ops[0].lit;
        prog->first_op = 1;
    }
    prog->contains = op_count == 2 && prog->flags == 0 && prog->ops[0].type == LMOP_SEARCH &&
                     prog->ops[1].type == LMOP_ACCEPT;
    return 1;
}

// Walk a decoded program over the window [base, end) of subject `s`. Returns
// 1/0 for match. LIT anchors at `base`; SUFFIX/END anchor at `end`; SEARCH scans
// within the window. For LIKE the window is the whole string [0, slen); the
// RLIKE driver calls this once per newline-free window (a `%`/`.*` gap inside a
// window is dotall because a window never contains a newline).
__attribute__((always_inline)) inline int match_window(
        const LikeProgram* prog, const uint8_t* s, uint32_t base, uint32_t end) {
    // Anchored-prefix fast reject (hoisted ops[0] LIT): the tightest possible
    // path for the common "doesn't start with the prefix" case.
    const uint32_t win = end - base;   // base <= end always (driver guarantees)
    const uint32_t prefix_len = prog->prefix_len;
    if (prefix_len) {
        if (prefix_len > win) return 0;
        if (prog->prefix_mask != 0 && win >= 8) {
            uint64_t loaded;
            std::memcpy(&loaded, s + base, 8);
            if ((loaded & prog->prefix_mask) != prog->prefix_packed) return 0;
        } else if (std::memcmp(s + base, prog->prefix_lit, prefix_len) != 0) {
            return 0;
        }
    }

    uint32_t cursor = base + prefix_len;
    const uint32_t tail_reserve = prog->tail_reserve;
    const uint8_t count = prog->op_count;

    for (uint8_t oi = prog->first_op; oi < count; ++oi) {
        const Op& o = prog->ops[oi];

        if (o.type == LMOP_LIT) {
            if (static_cast<uint64_t>(cursor) + o.len > end) return 0;
            if (o.mask != 0 && static_cast<uint64_t>(cursor) + 8 <= end) {
                // Fast path: one unaligned 8-byte load + masked register compare
                // (literal <= 8 bytes, >= 8 bytes remain). The rare short tail
                // falls through to memcmp.
                uint64_t loaded;
                std::memcpy(&loaded, s + cursor, 8);
                if ((loaded & o.mask) != o.packed) return 0;
            } else if (std::memcmp(s + cursor, o.lit, o.len) != 0) {
                return 0;
            }
            cursor += o.len;

        } else if (o.type == LMOP_SKIP) {
            if (static_cast<uint64_t>(cursor) + o.len > end) return 0;
            cursor += o.len;

        } else if (o.type == LMOP_SEARCH) {
            // Search region is [cursor, end - tail_reserve): the reserved suffix
            // tail is off-limits so a middle literal can't land inside it.
            if (static_cast<uint64_t>(cursor) + tail_reserve + o.len > end) return 0;
            // Substring search over the candidate starts [cursor, last start].
            // len >= 2 uses the two-byte NEON anchor; len == 1 (the common
            // `%x%y%` shape) and non-NEON builds use memchr + memcmp.
            const uint8_t* limit = s + (end - tail_reserve) - o.len + 1;  // last start + 1
            const uint8_t* hit = search_literal(s + cursor, limit, o.lit, o.len);
            if (hit == nullptr) return 0;
            cursor = static_cast<uint32_t>(hit - s) + o.len;

        } else if (o.type == LMOP_SUFFIX) {
            // Terminal: the last `len` bytes of the window must equal the
            // literal, and the consumed prefix must not overlap the suffix.
            if (o.len > win) return 0;
            if (cursor > end - o.len) return 0;
            return std::memcmp(s + (end - o.len), o.lit, o.len) == 0 ? 1 : 0;

        } else if (o.type == LMOP_END) {
            return cursor == end ? 1 : 0;

        } else if (o.type == LMOP_TAIL_NO_NEWLINE) {
            // Trailing `.*$` with nothing after it: accept iff no '\n' remains
            // between cursor and window end. One memchr, no forward search.
            return std::memchr(s + cursor, '\n', end - cursor) == nullptr ? 1 : 0;

        } else {  // LMOP_ACCEPT
            return 1;
        }
    }
    // A well-formed program always ends in a terminal op.
    return 0;
}

// RLIKE line-window driver. Non-dotall `.*`/`.+` gaps confine the whole match to
// a single line, so the match reduces to running the (dotall-within-a-line)
// program over the right newline-free window(s), selected by the anchors:
//   `^…$`  one line only — a `\n` means a gap can't span it, so no match
//   `^…`   line 0 (segment 0 pinned to text start)
//   `…$`   the last line (last segment pinned to text end)
//   else   any line — try each in turn
// Anchored-prefix fast reject at text start — cheap O(prefix) check used before
// the O(n) newline scan so an anchored-start pattern rejects the common
// "doesn't start with the prefix" rows as fast as the DFA (first byte), instead
// of scanning the whole row for a newline it will never use.
__attribute__((always_inline)) inline bool prefix_rejects(
        const LikeProgram* prog, const uint8_t* s, uint32_t slen) {
    const uint32_t pl = prog->prefix_len;
    if (!pl) return false;
    if (pl > slen) return true;
    if (prog->prefix_mask != 0 && slen >= 8) {
        uint64_t loaded;
        std::memcpy(&loaded, s, 8);
        return (loaded & prog->prefix_mask) != prog->prefix_packed;
    }
    return std::memcmp(s, prog->prefix_lit, pl) != 0;
}

inline int match_rlike(const LikeProgram* prog, const uint8_t* s, uint32_t slen) {
    const bool as = (prog->flags & LFLAG_ANCHOR_START) != 0;
    const bool ae = (prog->flags & LFLAG_ANCHOR_END) != 0;

    if (as && ae) {
        if (prefix_rejects(prog, s, slen)) return 0;
        if (std::memchr(s, '\n', slen) != nullptr) return 0;
        return match_window(prog, s, 0, slen);
    }
    if (as) {
        if (prefix_rejects(prog, s, slen)) return 0;
        const void* nl = std::memchr(s, '\n', slen);
        const uint32_t hi = nl ? static_cast<uint32_t>(static_cast<const uint8_t*>(nl) - s)
                               : slen;
        return match_window(prog, s, 0, hi);
    }
    if (ae) {
        uint32_t lo = 0;
        for (uint32_t i = slen; i-- > 0;) {
            if (s[i] == '\n') { lo = i + 1; break; }
        }
        return match_window(prog, s, lo, slen);
    }
    uint32_t lo = 0;
    for (;;) {
        const void* nl = std::memchr(s + lo, '\n', slen - lo);
        const uint32_t hi = nl ? static_cast<uint32_t>(static_cast<const uint8_t*>(nl) - s)
                               : slen;
        if (match_window(prog, s, lo, hi)) return 1;
        if (nl == nullptr) break;
        lo = hi + 1;
    }
    return 0;
}

// Dispatch: LIKE (flags == 0) runs the whole-string window; RLIKE with
// non-dotall gaps (LFLAG_LINE_DRIVER) runs the per-line driver.
__attribute__((always_inline)) inline int match(
        const LikeProgram* prog, const uint8_t* s, uint32_t slen) {
    if (prog->contains) {
        const Op& o = prog->ops[0];
        return o.len <= slen && search_literal(s, s + slen - o.len + 1, o.lit, o.len) != nullptr;
    }
    if (prog->flags & LFLAG_LINE_DRIVER) return match_rlike(prog, s, slen);
    return match_window(prog, s, 0, slen);
}

// Convenience one-shot (decode + match). Returns 1/0/-1 (-1 = malformed blob).
// Used for the kernel's one-time format validation; the hot path decodes once
// and calls match() per row.
inline int match_blob(const uint8_t* blob, size_t blob_len,
                      const uint8_t* s, uint32_t slen) {
    LikeProgram prog;
    if (!decode(blob, blob_len, &prog)) return -1;
    return match(&prog, s, slen);
}

}  // namespace tyran::literal_program
