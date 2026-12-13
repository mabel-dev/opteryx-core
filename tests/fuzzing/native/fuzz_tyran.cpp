// Fuzz tyran against RE2: one pattern, an optional replacement template and a
// handful of subjects in; every answer tyran gives must be RE2's.
//
// THE ORACLE IS RE2. Tyran promises "RE2 syntax, RE2 answers, over bytes", and
// parses with RE2's parser in Latin-1 under LikePerl without UnicodeGroups — so
// any pattern tyran accepts, RE2 (Latin-1, default Perl-like options) parses to
// the same tree, and its answer is by definition the right one. Everything after
// the parse is tyran's own code and is what this checks: the emitter, the tier
// choice, the prefilter, the lazy DFA, BitState, the thread-list simulation,
// count, replace_all and extract, and the match-only tiers of compile_for_match.
//
// A pattern tyran refuses is a pass: refusing is documented behaviour. A pattern
// RE2 cannot build (its memory budget) is skipped. A disagreement prints the
// case and aborts, which libFuzzer and the generator both record as a crash.
// The sanitizers stay on as a second oracle for memory errors.
//
// Input: flags byte (bit 0: has a template), u8 length + pattern, u8 length +
// template, then subjects as u16 little-endian length + bytes until the end.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <vector>

#include "re2/re2.h"
#include "re2/regexp.h"
#include "tyran/compile.h"
#include "tyran/matcher.h"
#include "tyran/program.h"

namespace {

// Whether the parsed tree holds a literal above 0x7F, raw or escaped.
bool non_ascii_literal(re2::Regexp* re) {
    if (re->op() == re2::kRegexpLiteral) return re->rune() > 0x7F;
    if (re->op() == re2::kRegexpLiteralString)
        return std::any_of(re->runes(), re->runes() + re->nrunes(), [](re2::Rune r) { return r > 0x7F; });
    for (int i = 0; i < re->nsub(); ++i)
        if (non_ascii_literal(re->sub()[i])) return true;
    return false;
}

// Whether `re` can match the empty string (the same rule tyran's compiler uses).
bool nullable(re2::Regexp* re) {
    switch (re->op()) {
    case re2::kRegexpEmptyMatch:
    case re2::kRegexpStar:
    case re2::kRegexpQuest:
    case re2::kRegexpBeginLine:
    case re2::kRegexpEndLine:
    case re2::kRegexpWordBoundary:
    case re2::kRegexpNoWordBoundary:
    case re2::kRegexpBeginText:
    case re2::kRegexpEndText:
        return true;
    case re2::kRegexpPlus:
    case re2::kRegexpCapture:
        return nullable(re->sub()[0]);
    case re2::kRegexpConcat:
        return std::all_of(re->sub(), re->sub() + re->nsub(), nullable);
    case re2::kRegexpAlternate:
        return std::any_of(re->sub(), re->sub() + re->nsub(), nullable);
    default:
        return false;
    }
}

// Whether the simplified tree holds a `*` or `+` over a body that can match
// empty. There tyran follows Perl (an empty iteration ends the loop) and RE2
// has no consistent answer (docs/TYRAN_EMPTY_ITERATION_DESIGN.md), so RE2
// cannot judge where a match ends or what its groups hold.
bool loop_over_nullable(re2::Regexp* re) {
    if ((re->op() == re2::kRegexpStar || re->op() == re2::kRegexpPlus) && nullable(re->sub()[0])) return true;
    return std::any_of(re->sub(), re->sub() + re->nsub(), loop_over_nullable);
}

std::string show(std::string_view s) {
    std::string out = "\"";
    for (unsigned char c : s) {
        if (c == '\\' || c == '"') {
            out += '\\';
            out += static_cast<char>(c);
        } else if (c >= 0x20 && c < 0x7f) {
            out += static_cast<char>(c);
        } else {
            char hex[8];
            std::snprintf(hex, sizeof hex, "\\x%02x", c);
            out += hex;
        }
    }
    return out + "\"";
}

struct Case {
    std::string_view pattern;
    const std::string_view* templ;
    const tyran::Program* program;
};

[[noreturn]] void fail(const Case& c, const char* what, std::string_view subject, const std::string& got,
                       const std::string& want) {
    std::fprintf(stderr,
                 "\nTYRAN DISAGREES WITH RE2: %s\n  pattern  %s\n  template %s\n  tier     %d\n"
                 "  subject  %s\n  tyran    %s\n  re2      %s\n",
                 what, show(c.pattern).c_str(), c.templ ? show(*c.templ).c_str() : "(none)",
                 c.program ? static_cast<int>(c.program->tier) : -1, show(subject).c_str(), got.c_str(),
                 want.c_str());
    std::abort();
}

void check(bool ok, const Case& c, const char* what, std::string_view subject = {}) {
    if (!ok) {
        fail(c, what, subject, "-", "-");
    }
}

std::string span(const std::string& s, size_t begin, size_t end) {
    if (begin == tyran::kNoPosition) {
        return "(unset)";
    }
    return std::to_string(begin) + ".." + std::to_string(end) + " " + show(std::string_view(s).substr(begin, end - begin));
}

std::string span(const std::string& s, const re2::StringPiece& piece) {
    if (piece.data() == nullptr) {
        return "(unset)";
    }
    size_t begin = piece.data() - s.data();
    return span(s, begin, begin + piece.size());
}

bool decode(const std::string& blob, tyran::Program& program) {
    std::string error;
    return tyran::decode(reinterpret_cast<const uint8_t*>(blob.data()), blob.size(), program, error);
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    // ── unpack ───────────────────────────────────────────────────────────────
    size_t at = 0;
    auto take8 = [&](std::string_view& out) {
        if (at >= size) return false;
        size_t n = data[at++];
        if (at + n > size) return false;
        out = std::string_view(reinterpret_cast<const char*>(data + at), n);
        at += n;
        return true;
    };
    if (size < 1) return 0;
    const bool has_template = data[at++] & 1;
    std::string_view pattern, templ_text;
    if (!take8(pattern) || !take8(templ_text)) return 0;
    std::vector<std::string> subjects;
    while (at + 2 <= size && subjects.size() < 64) {
        size_t n = data[at] | (size_t(data[at + 1]) << 8);
        at += 2;
        n = std::min(n, size - at);
        subjects.emplace_back(reinterpret_cast<const char*>(data + at), n);
        at += n;
    }
    const std::string_view* templ = has_template ? &templ_text : nullptr;
    Case c{pattern, templ, nullptr};

    // ── compile both ways ────────────────────────────────────────────────────
    std::string blob, match_blob, plain_blob, error;
    const bool plain_ok = tyran::compile(pattern, nullptr, plain_blob, error);
    const bool match_ok = tyran::compile_for_match(pattern, match_blob, error);
    check(plain_ok == match_ok, c, "compile and compile_for_match disagree on accepting the pattern");
    if (!plain_ok) {
        check(!error.empty(), c, "refused without a message");
        return 0;
    }
    const bool ok = templ ? tyran::compile(pattern, templ, blob, error) : (blob = plain_blob, true);
    if (!ok) {
        check(!error.empty(), c, "template refused without a message");
        return 0;
    }

    tyran::Program program, match_program;
    check(decode(blob, program), c, "own blob does not decode");
    check(decode(match_blob, match_program), c, "own match blob does not decode");
    check(tyran::serialize(program) == blob, c, "decode/serialize round trip changed the blob");
    check(!tyran::match_only(program.tier), c, "compile() chose a match-only tier");
    c.program = &program;

    // Every program carries its instructions: the same program forced onto the
    // general tier must give the same answers, which localises a tier bug.
    tyran::Program general = program, match_general = match_program;
    general.tier = tyran::Tier::kGeneral;
    match_general.tier = tyran::Tier::kGeneral;

    // ── the oracle ───────────────────────────────────────────────────────────
    RE2::Options options;
    options.set_encoding(RE2::Options::EncodingLatin1);
    options.set_log_errors(false);
    options.set_max_mem(int64_t{1} << 28);
    // The vendored RE2 misses matches when an alternation factors out a leading
    // non-ASCII literal: `\xe9|\xe9_` never matches "\xe9" (its prefix
    // accelerator searches for the wrong bytes; google-re2 1.1 gets it right).
    // A leading always-true `(?:\b|\B)` keeps that accelerator off and moves no
    // group number, but it trips another vendored-RE2 fault: with it,
    // `(?:|\n\B*)*` on "\nb" prefers `\n` at 0 over the empty match RE2 gives
    // without it. So the prefix goes only where the first fault can bite.
    const auto parse_flags = static_cast<re2::Regexp::ParseFlags>(
        (re2::Regexp::LikePerl & ~re2::Regexp::UnicodeGroups) | re2::Regexp::Latin1);
    re2::Regexp* tree = re2::Regexp::Parse(std::string(pattern), parse_flags, nullptr);
    const bool needs_prefix = tree != nullptr && non_ascii_literal(tree);
    bool positions = true; // false: RE2 judges is_match only
    if (tree != nullptr) {
        re2::Regexp* simple = tree->Simplify();
        if (simple != nullptr) {
            positions = !loop_over_nullable(simple);
            simple->Decref();
        }
        tree->Decref();
    }
    const std::string oracle_pattern = (needs_prefix ? "(?:\\b|\\B)" : "") + std::string(pattern);
    RE2 re(oracle_pattern, options);
    if (!re.ok()) {
        return 0; // RE2 parsed it (tyran did) but could not build it within budget
    }
    check(static_cast<uint32_t>(re.NumberOfCapturingGroups()) == program.group_count, c, "group count differs");
    const uint32_t groups = program.group_count;
    const uint32_t slots = 2 * (groups + 1);
    std::string rewrite;
    if (templ) {
        rewrite.assign(templ->data(), templ->size());
        std::string why;
        check(re.CheckRewriteString(rewrite, &why), c, "tyran accepted a template RE2 rejects");
    }

    tyran::Matcher matcher(program), general_matcher(general);
    tyran::Matcher match_matcher(match_program), match_general_matcher(match_general);
    std::vector<re2::StringPiece> sub(groups + 1);
    std::vector<size_t> caps(slots);

    for (const std::string& s : subjects) {
        const auto* p = reinterpret_cast<const uint8_t*>(s.data());
        const size_t n = s.size();
        const re2::StringPiece text(s.data(), n);

        // is_match, on all four programs
        const bool want_match = RE2::PartialMatch(text, re);
        for (auto* m : {&matcher, &general_matcher, &match_matcher, &match_general_matcher}) {
            bool got = m->is_match(p, n);
            if (got != want_match) {
                const char* which = m == &matcher ? "is_match" : m == &general_matcher ? "is_match (general tier)"
                                  : m == &match_matcher ? "is_match (compile_for_match)"
                                                        : "is_match (compile_for_match, general tier)";
                fail(c, which, s, got ? "match" : "no match", want_match ? "match" : "no match");
            }
        }

        if (!positions) continue;

        // count: RE2's number of global replacements
        std::string scratch(s);
        const size_t want_count = RE2::GlobalReplace(&scratch, re, "");
        for (auto* m : {&matcher, &general_matcher}) {
            size_t got = m->count(p, n);
            if (got != want_count) {
                fail(c, m == &matcher ? "count" : "count (general tier)", s, std::to_string(got),
                     std::to_string(want_count));
            }
        }

        // replace_all
        if (templ) {
            std::string want(s);
            RE2::GlobalReplace(&want, re, rewrite);
            for (auto* m : {&matcher, &general_matcher}) {
                std::string got;
                if (!m->replace_all(p, n, got)) got = s;
                if (got != want) {
                    fail(c, m == &matcher ? "replace_all" : "replace_all (general tier)", s, show(got), show(want));
                }
            }
        }

        // extract every group of the first match
        const bool first = re.Match(text, 0, n, RE2::UNANCHORED, sub.data(), groups + 1);
        for (uint32_t g = 0; g <= groups; ++g) {
            for (auto* m : {&matcher, &general_matcher}) {
                size_t begin = 0, len = 0;
                bool got = m->extract(p, n, g, begin, len);
                std::string got_text = got ? span(s, begin, begin == tyran::kNoPosition ? 0 : begin + len) : "(no match)";
                std::string want_text = first ? span(s, sub[g]) : "(no match)";
                if (got_text != want_text) {
                    fail(c, m == &matcher ? "extract" : "extract (general tier)", s,
                         "group " + std::to_string(g) + " " + got_text, "group " + std::to_string(g) + " " + want_text);
                }
            }
        }

        // find from a range of start offsets, every capture
        std::vector<size_t> starts;
        if (n <= 24) {
            for (size_t i = 0; i <= n; ++i) starts.push_back(i);
        } else {
            starts = {0, 1, n / 3, n / 2, n - 1, n};
        }
        for (size_t start : starts) {
            const bool want = re.Match(text, start, n, RE2::UNANCHORED, sub.data(), groups + 1);
            for (auto* m : {&matcher, &general_matcher}) {
                bool got = m->find(p, n, start, caps.data(), slots);
                std::string got_text = got ? "" : "(no match)", want_text = want ? "" : "(no match)";
                for (uint32_t g = 0; g <= groups; ++g) {
                    if (got) got_text += " [" + span(s, caps[2 * g], caps[2 * g + 1]) + "]";
                    if (want) want_text += " [" + span(s, sub[g]) + "]";
                }
                if (got_text != want_text) {
                    fail(c, m == &matcher ? "find" : "find (general tier)", s,
                         "from " + std::to_string(start) + got_text, "from " + std::to_string(start) + want_text);
                }
            }
        }
    }
    return 0;
}
