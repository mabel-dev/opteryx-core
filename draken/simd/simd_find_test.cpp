// simd_find_test.cpp — oracle test for draken's substring search primitives and
// the parquet page search built on them.
//
// `make simd-find-test` (in `make q`). Every search result is compared with a
// naive scalar scan over haystacks drawn from a tiny alphabet, so candidates
// (anchor-byte coincidences that are not matches) are COMMON, and every anchor
// pair of every needle is exercised — not just the pair the heuristic picks.
// Lengths straddle the 64-byte and 16-byte loop boundaries and the scalar tail.

#include "simd_find.h"
#include "../../rugo/src/parquet/page_search.hpp"
#include "utf8.h"   // third_party/utf8h: the fold draken_utf8ci applies to NVARCHAR

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <string>
#include <vector>

static size_t naive_find(const uint8_t* h, size_t hl, const uint8_t* p, size_t pl) {
    if (pl == 0) return 0;
    if (hl < pl) return SIZE_MAX;
    for (size_t i = 0; i + pl <= hl; ++i)
        if (std::memcmp(h + i, p, pl) == 0) return i;
    return SIZE_MAX;
}

static int failures = 0;
#define CHECK(cond, ...) do { if (!(cond)) { ++failures; std::printf("FAIL %s:%d: ", __FILE__, __LINE__); std::printf(__VA_ARGS__); std::printf("\n"); if (failures > 20) std::exit(1); } } while (0)

int main() {
    std::mt19937 rng(20261022);
    const std::string alphabet = "ab ";
    // --- simd_find_cs / simd_find_cs_pair vs the naive scan ------------------
    const std::vector<std::string> needles = {
        "a", "ab", "ba", "b a", "aa", "bb ", "abab", "a b a", std::string(40, 'b'),
        "ab ab ab ", std::string(17, 'a') + "b", "b" + std::string(63, 'a') + "b"};
    const std::vector<size_t> hay_lens = {0, 1, 2, 3, 15, 16, 17, 31, 32, 33, 63, 64, 65,
                                          100, 127, 128, 129, 200, 255, 256, 257, 1000, 4096, 5000};
    long cases = 0;
    for (size_t hl : hay_lens) {
        for (int rep = 0; rep < 40; ++rep) {
            std::vector<uint8_t> hay(hl + 64);   // slack so over-reads would be visible under ASan only if real
            for (size_t i = 0; i < hl; ++i) hay[i] = static_cast<uint8_t>(alphabet[rng() % alphabet.size()]);
            // Occasionally plant a needle at the very end / start.
            for (const std::string& ns : needles) {
                const uint8_t* p = reinterpret_cast<const uint8_t*>(ns.data());
                const size_t pl = ns.size();
                if (rep % 7 == 1 && pl <= hl) std::memcpy(hay.data() + hl - pl, p, pl);
                if (rep % 7 == 2 && pl <= hl) std::memcpy(hay.data(), p, pl);
                const size_t want = naive_find(hay.data(), hl, p, pl);
                const size_t got = simd_find_cs(hay.data(), hl, p, pl);
                CHECK(got == want, "simd_find_cs hl=%zu needle='%s' want=%zu got=%zu", hl, ns.c_str(), want, got);
                CHECK(simd_contains_cs(hay.data(), hl, p, pl) == (want != SIZE_MAX), "contains hl=%zu", hl);
                ++cases;
                if (pl >= 2) {
                    for (size_t a = 0; a < pl; ++a)
                        for (size_t b = a + 1; b < pl; ++b) {
                            const size_t g2 = simd_find_cs_pair(hay.data(), hl, p, pl, a, b);
                            CHECK(g2 == want, "pair(%zu,%zu) hl=%zu needle='%s' want=%zu got=%zu", a, b, hl, ns.c_str(), want, g2);
                            const size_t g3 = simd_find_cs_pair(hay.data(), hl, p, pl, b, a);
                            CHECK(g3 == want, "pair swapped (%zu,%zu) hl=%zu", b, a, hl);
                            ++cases;
                        }
                    size_t pa = 0, pb = 0;
                    simd_pick_pair(hay.data(), hl, p, pl, &pa, &pb);
                    CHECK(pa < pb && pb < pl, "pick_pair gave (%zu,%zu) for pl=%zu", pa, pb, pl);
                    const size_t g4 = simd_find_cs_pair(hay.data(), hl, p, pl, pa, pb);
                    CHECK(g4 == want, "picked pair hl=%zu needle='%s'", hl, ns.c_str());
                }
            }
        }
    }
    // Rarest-byte choice: with 'x' absent from the sample, the pair must take
    // both 'x' positions; with everything equally common it stays first+last.
    {
        std::string sample;
        for (int i = 0; i < 500; ++i) sample += "ab";   // 'x' absent, 'a'/'b' equally common
        const uint8_t* s = reinterpret_cast<const uint8_t*>(sample.data());
        const std::string pat = "axbxa";
        size_t a = 9, b = 9;
        simd_pick_pair(s, sample.size(), reinterpret_cast<const uint8_t*>(pat.data()), pat.size(), &a, &b);
        CHECK(a == 1 && b == 3, "rare pair expected (1,3) got (%zu,%zu)", a, b);
        const std::string pat2 = "aaaa";
        simd_pick_pair(s, sample.size(), reinterpret_cast<const uint8_t*>(pat2.data()), pat2.size(), &a, &b);
        CHECK(a == 0 && b == 3, "tie pair expected (0,3) got (%zu,%zu)", a, b);
    }
    // --- simd_find_ci (ASCII fold) vs a naive folded scan --------------------
    // Mixed-case letters so either-case anchor hits are common, '@'/'['/'`'/'{'
    // (the bytes either side of A-Z and a-z, which must NOT fold), and 0xC1/0xE1
    // (Latin-1 'Á'/'á': high bytes that ASCII folding leaves alone).
    {
        const std::string ci_alpha = "aAbB @[`{\xC1\xE1";
        auto lower = [](uint8_t c) { return (c >= 'A' && c <= 'Z') ? static_cast<uint8_t>(c + 32) : c; };
        auto naive_ci = [&](const uint8_t* h, size_t hl, const uint8_t* p, size_t pl) -> size_t {
            if (pl == 0) return 0;
            for (size_t i = 0; i + pl <= hl; ++i) {
                size_t k = 0;
                while (k < pl && lower(h[i + k]) == p[k]) ++k;
                if (k == pl) return i;
            }
            return SIZE_MAX;
        };
        // Needles as written (folded before the call): every class above, 1 byte
        // (the memchr path), self-overlapping, and spanning the 16/64-byte blocks.
        const std::vector<std::string> ci_needles = {
            "a", "B", "@", "`", "\xC1", "ab", "Ba", "a@", "[b", "`{", "a\xE1", "aA", "BbB",
            "a b", std::string(40, 'A'), "Ab@" + std::string(14, 'b') + "{", "b" + std::string(63, 'A') + "b"};
        for (size_t hl : hay_lens) {
            for (int rep = 0; rep < 40; ++rep) {
                std::vector<uint8_t> hay(hl + 64);
                for (size_t i = 0; i < hl; ++i) hay[i] = static_cast<uint8_t>(ci_alpha[rng() % ci_alpha.size()]);
                for (const std::string& ns : ci_needles) {
                    std::string folded(ns);
                    for (char& ch : folded) ch = static_cast<char>(lower(static_cast<uint8_t>(ch)));
                    const uint8_t* p = reinterpret_cast<const uint8_t*>(folded.data());
                    const size_t pl = folded.size();
                    // Plant the needle AS WRITTEN (mixed case) at the end / start.
                    if (rep % 7 == 1 && pl <= hl) std::memcpy(hay.data() + hl - pl, ns.data(), pl);
                    if (rep % 7 == 2 && pl <= hl) std::memcpy(hay.data(), ns.data(), pl);
                    const size_t want = naive_ci(hay.data(), hl, p, pl);
                    const size_t got = simd_find_ci(hay.data(), hl, p, pl);
                    CHECK(got == want, "simd_find_ci hl=%zu needle='%s' want=%zu got=%zu", hl, ns.c_str(), want, got);
                    CHECK(simd_contains_ci(hay.data(), hl, p, pl) == (want != SIZE_MAX), "contains_ci hl=%zu", hl);
                    ++cases;
                }
            }
        }
        // Folding is ASCII only: '@' (0x40) and '[' (0x5B) are not 'a'-1/'z'+1's
        // upper case, and the high byte 0xC1 does not match 0xE1.
        const uint8_t h1[] = {'@', '[', 0xC1};
        CHECK(simd_find_ci(h1, 3, reinterpret_cast<const uint8_t*>("`"), 1) == SIZE_MAX, "'@' must not fold to '`'");
        CHECK(simd_find_ci(h1, 3, reinterpret_cast<const uint8_t*>("{"), 1) == SIZE_MAX, "'[' must not fold to '{'");
        CHECK(simd_find_ci(h1, 3, reinterpret_cast<const uint8_t*>("\xE1"), 1) == SIZE_MAX, "0xC1 must not fold to 0xE1");
        // Every haystack byte 0-255 against every folded needle byte, through the
        // memchr path (1 byte) and the SIMD pair loop (2 bytes over a 70-byte run).
        std::vector<uint8_t> run(70);
        for (int c = 0; c < 256; ++c) {
            std::fill(run.begin(), run.end(), static_cast<uint8_t>(c));
            for (int p = 0; p < 256; ++p) {
                if (p >= 'A' && p <= 'Z') continue;   // a folded needle has no upper case
                const uint8_t pat[2] = {static_cast<uint8_t>(p), static_cast<uint8_t>(p)};
                const bool eq = lower(static_cast<uint8_t>(c)) == p;
                CHECK((simd_find_ci(run.data(), 1, pat, 1) == 0) == eq, "byte %d vs needle %d (1)", c, p);
                CHECK((simd_find_ci(run.data(), run.size(), pat, 2) == 0) == eq, "byte %d vs needle %d (2)", c, p);
                cases += 2;
            }
        }
    }
    // --- page search over [len32][bytes]... regions vs per-value oracle ------
    const std::vector<size_t> vlens = {0, 1, 2, 3, 5, 32, 97, 98};   // 32/97/98: prefix bytes look like needle bytes
    for (int rep = 0; rep < 60; ++rep) {
        const size_t nvals = 1 + rng() % 400;
        std::vector<uint8_t> region;
        std::vector<std::string> vals;
        for (size_t v = 0; v < nvals; ++v) {
            const size_t n = vlens[rng() % vlens.size()];
            std::string s;
            for (size_t i = 0; i < n; ++i) s.push_back(alphabet[rng() % alphabet.size()]);
            vals.push_back(s);
            const int32_t len = static_cast<int32_t>(n);
            const uint8_t* lp = reinterpret_cast<const uint8_t*>(&len);
            region.insert(region.end(), lp, lp + 4);
            region.insert(region.end(), s.begin(), s.end());
        }
        // Pad large regions past the 4 KiB sampling threshold now and then.
        for (const std::string& ns : needles) {
            std::vector<uint8_t> hit(nvals, 0);
            const uint32_t marked = rugo::page_search::mark_values_containing<false>(
                region.data(), region.size(), static_cast<uint32_t>(nvals),
                reinterpret_cast<const uint8_t*>(ns.data()), ns.size(), hit.data());
            uint32_t want_marked = 0;
            for (size_t v = 0; v < nvals; ++v) {
                const bool want = vals[v].find(ns) != std::string::npos;
                CHECK(hit[v] == (want ? 1 : 0), "page_search rep=%d value %zu needle='%s' want=%d got=%d", rep, v, ns.c_str(), (int)want, (int)hit[v]);
                want_marked += want;
            }
            CHECK(marked == want_marked, "page_search marked=%u want=%u", marked, want_marked);
            ++cases;
        }
    }
    // --- =, IN, prefix and suffix over the same regions vs a per-value oracle ---
    {
        namespace ps = rugo::page_search;
        const std::vector<std::string> pats = {"a", "ab", " b", "aba", std::string(13, 'a'), "ab ab ab "};
        std::vector<std::string> many;   // more than one member: the set path
        for (char a : alphabet) for (char b : alphabet) many.push_back({a, b});
        many.push_back("");
        for (int rep = 0; rep < 60; ++rep) {
            const uint32_t nvals = 1 + rng() % 400;
            std::vector<uint8_t> region;
            std::vector<std::string> vals;
            for (uint32_t v = 0; v < nvals; ++v) {
                std::string s;
                if (rng() % 4 == 0) s = pats[rng() % pats.size()];
                else for (size_t i = 0, n = vlens[rng() % vlens.size()]; i < n; ++i) s.push_back(alphabet[rng() % alphabet.size()]);
                const uint32_t len = static_cast<uint32_t>(s.size());
                const uint8_t* lp = reinterpret_cast<const uint8_t*>(&len);
                region.insert(region.end(), lp, lp + 4);
                region.insert(region.end(), s.begin(), s.end());
                vals.push_back(std::move(s));
            }
            region.shrink_to_fit();   // so ASan sees any read past the page
            for (const std::string& pat : pats) {
                std::vector<uint8_t> pre(nvals, 0), suf(nvals, 0), eq(nvals, 0);
                ps::mark_values_affix<false>(region.data(), region.size(), nvals, pat, pre.data());
                ps::mark_values_affix<true>(region.data(), region.size(), nvals, pat, suf.data());
                ps::mark_values_equal(region.data(), region.size(), nvals, {pat}, eq.data());
                for (uint32_t v = 0; v < nvals; ++v) {
                    CHECK(pre[v] == vals[v].starts_with(pat), "prefix value %u pat='%s'", v, pat.c_str());
                    CHECK(suf[v] == vals[v].ends_with(pat), "suffix value %u pat='%s'", v, pat.c_str());
                    CHECK(eq[v] == (vals[v] == pat), "equal value %u pat='%s'", v, pat.c_str());
                }
                cases += 3;
            }
            std::vector<uint8_t> in(nvals, 0);
            ps::mark_values_equal(region.data(), region.size(), nvals, many, in.data());
            for (uint32_t v = 0; v < nvals; ++v)
                CHECK(in[v] == (vals[v].size() == 2 || vals[v].empty()), "in value %u", v);
            // One value more than the page holds, and a page cut mid-value: both throw.
            in.push_back(0);
            for (const size_t cut : {size_t{0}, size_t{1}}) {
                bool refused = false;
                try {
                    ps::mark_values_equal(region.data(), region.size() - cut, nvals + (cut == 0), {"a"}, in.data());
                } catch (const std::runtime_error&) { refused = true; }
                CHECK(refused, "corrupt page accepted (cut %zu)", cut);
            }
            cases += 3;
        }
    }
    // --- CI page search vs a per-value folded oracle --------------------------
    // Mixed case, the non-folding neighbours, and lengths whose prefix byte is a
    // letter of EITHER case (65 'A', 66 'B', 97 'a', 98 'b') or a neighbour (64
    // '@', 91 '[', 96 '`', 123 '{'), so prefix bytes look like needle bytes under
    // the fold too. Large regions (> 4 KiB) take simd_pick_pair_ci's anchors.
    {
        const std::string ci_alpha = "aAbB @[`{";
        const std::vector<size_t> ci_vlens = {0, 1, 2, 3, 32, 64, 65, 66, 91, 96, 97, 98, 123};
        const std::vector<std::string> ci_needles = {
            "a", "B", "`", "{", "ab", "Ba", "a b", "@", "[B", "aAbB", std::string(30, 'b'), "B@" + std::string(20, 'A')};
        auto lower = [](char c) { return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + 32) : c; };
        for (int rep = 0; rep < 60; ++rep) {
            const size_t nvals = 1 + rng() % 400;
            std::vector<uint8_t> region;
            std::vector<std::string> vals;
            for (size_t v = 0; v < nvals; ++v) {
                const size_t n = ci_vlens[rng() % ci_vlens.size()];
                std::string s;
                for (size_t i = 0; i < n; ++i) s.push_back(ci_alpha[rng() % ci_alpha.size()]);
                vals.push_back(s);
                const int32_t len = static_cast<int32_t>(n);
                const uint8_t* lp = reinterpret_cast<const uint8_t*>(&len);
                region.insert(region.end(), lp, lp + 4);
                region.insert(region.end(), s.begin(), s.end());
            }
            for (const std::string& ns : ci_needles) {
                std::string folded(ns);
                for (char& c : folded) c = lower(c);
                std::vector<uint8_t> hit(nvals, 0);
                const uint32_t marked = rugo::page_search::mark_values_containing<true>(
                    region.data(), region.size(), static_cast<uint32_t>(nvals),
                    reinterpret_cast<const uint8_t*>(folded.data()), folded.size(), hit.data());
                uint32_t want_marked = 0;
                for (size_t v = 0; v < nvals; ++v) {
                    std::string fv(vals[v]);
                    for (char& c : fv) c = lower(c);
                    const bool want = fv.find(folded) != std::string::npos;
                    CHECK(hit[v] == (want ? 1 : 0), "ci page_search rep=%d value %zu needle='%s' want=%d got=%d", rep, v, ns.c_str(), (int)want, (int)hit[v]);
                    want_marked += want;
                }
                CHECK(marked == want_marked, "ci page_search marked=%u want=%u", marked, want_marked);
                ++cases;
            }
        }
        // A needle that is not lowercased is a caller bug: it throws, never "no hits".
        const uint8_t region[] = {1, 0, 0, 0, 'A'};
        uint8_t hit1 = 0;
        bool threw = false;
        try {
            rugo::page_search::mark_values_containing<true>(region, sizeof(region), 1,
                                                            reinterpret_cast<const uint8_t*>("A"), 1, &hit1);
        } catch (const std::logic_error&) { threw = true; }
        CHECK(threw, "an upper-case CI needle must throw");
        // simd_pick_pair_ci scores a letter by BOTH cases: 'q' is rare as 'q' but
        // common as 'Q', so the pair must avoid it.
        std::string sample;
        for (int i = 0; i < 500; ++i) sample += "QQxy";
        const std::string pat = "qxyz";   // 'z' absent, 'q' common (as Q), 'x'/'y' equally common
        size_t a = 9, b = 9;
        simd_pick_pair_ci(reinterpret_cast<const uint8_t*>(sample.data()), sample.size(),
                          reinterpret_cast<const uint8_t*>(pat.data()), pat.size(), &a, &b);
        CHECK(a == 1 && b == 3, "ci rare pair expected (1,3) got (%zu,%zu)", a, b);
    }
    // --- NVARCHAR arming proof (design §2) -----------------------------------
    // The page search answers NVARCHAR ILIKE with an ASCII fold on bytes, which is
    // exact for an all-ASCII needle only while utf8lwrcodepoint (the NVARCHAR
    // fold) never moves a codepoint across the ASCII boundary and agrees with the
    // ASCII fold on ASCII. Swept over every codepoint: a utf8h update breaking
    // either property fails here instead of silently dropping rows.
    for (int32_t cp = 0; cp <= 0x10FFFF; ++cp) {
        const int32_t l = utf8lwrcodepoint(cp);
        if ((cp < 0x80) != (l < 0x80)) { CHECK(false, "utf8lwrcodepoint(U+%04X) = U+%04X crosses the ASCII boundary", cp, l); }
        if (cp < 0x80) {
            const int32_t want = (cp >= 'A' && cp <= 'Z') ? cp + 32 : cp;
            if (l != want) { CHECK(false, "utf8lwrcodepoint(U+%04X) = U+%04X, ASCII fold gives U+%04X", cp, l, want); }
        }
    }
    ++cases;
    if (failures) { std::printf("simd_find_test: %d failures\n", failures); return 1; }
    std::printf("simd_find_test: OK (%ld cases)\n", cases);
    return 0;
}
