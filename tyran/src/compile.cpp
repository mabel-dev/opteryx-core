#include "tyran/compile.h"

#include <algorithm>
#include <array>
#include <map>
#include <stdexcept>
#include <vector>

#include "re2/regexp.h"
#include "re2/stringpiece.h"
#include "tyran/literal_program.h"
#include "tyran/program.h"
#include "tyran/set_walk.h"
#include "tyran/table_walk.h"

namespace tyran {

namespace {

using re2::Regexp;

// Byte semantics: a `[...]` member is one byte, so a multi-byte character in a
// class would silently become "any one of its bytes". Refuse it.
// shortcut: `\Q...\E` is honoured only outside a class, as RE2 does.
bool non_ascii_in_class(std::string_view p) {
    bool in_class = false;
    for (size_t i = 0; i < p.size(); ++i) {
        const unsigned char c = static_cast<unsigned char>(p[i]);
        if (c == '\\') {
            if (!in_class && i + 1 < p.size() && p[i + 1] == 'Q') {
                const size_t end = p.find("\\E", i + 2);
                if (end == std::string_view::npos) return false;
                i = end + 1;
            } else {
                ++i;
            }
        } else if (!in_class) {
            if (c == '[') {
                in_class = true;
                if (i + 1 < p.size() && p[i + 1] == '^') ++i;
                if (i + 1 < p.size() && p[i + 1] == ']') ++i; // a leading ] is a member
            }
        } else if (c == ']') {
            in_class = false;
        } else if (c == '[' && i + 1 < p.size() && p[i + 1] == ':') {
            const size_t end = p.find(":]", i + 2);
            if (end == std::string_view::npos) return false;
            i = end + 1;
        } else if (c >= 0x80) {
            return true;
        }
    }
    return false;
}

// True when the pattern turns case folding on: `(?i)`, `(?i:`, `(?si)`, ...
bool sets_fold_case(std::string_view p) {
    for (size_t i = p.find("(?"); i != std::string_view::npos; i = p.find("(?", i + 2)) {
        for (size_t j = i + 2; j < p.size(); ++j) {
            const char c = p[j];
            if (c == 'i') return true;
            if (c != 'm' && c != 's' && c != 'U') break; // `-`, `:`, `)`, `P<`, ...
        }
    }
    return false;
}

bool has_non_ascii(std::string_view p) {
    for (const char c : p)
        if (static_cast<unsigned char>(c) >= 0x80) return true;
    return false;
}

bool nullable(Regexp* re) {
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
        for (int i = 0; i < re->nsub(); ++i)
            if (!nullable(re->sub()[i])) return false;
        return true;
    case re2::kRegexpAlternate:
        for (int i = 0; i < re->nsub(); ++i)
            if (nullable(re->sub()[i])) return true;
        return false;
    default:
        return false;
    }
}

class Emitter {
public:
    explicit Emitter(Program& program) : program_(program) {}

    // Appends the code for `re`; control falls out of the end of it. False
    // (with error_) when the tree holds something tyran does not run.
    bool emit(Regexp* re) {
        if (program_.insts.size() >= kMaxInsts) return refuse("pattern too large");
        const bool greedy = (re->parse_flags() & Regexp::NonGreedy) == 0;
        switch (re->op()) {
        case re2::kRegexpEmptyMatch:
            return true;
        case re2::kRegexpNoMatch:
            push(Op::kFail);
            return true;
        case re2::kRegexpLiteral:
            return literal(re->rune(), (re->parse_flags() & Regexp::FoldCase) != 0);
        case re2::kRegexpLiteralString:
            for (int i = 0; i < re->nrunes(); ++i)
                if (!literal(re->runes()[i], (re->parse_flags() & Regexp::FoldCase) != 0))
                    return false;
            return true;
        case re2::kRegexpAnyChar:
        case re2::kRegexpAnyByte: {
            ByteSet all{{~uint64_t{0}, ~uint64_t{0}, ~uint64_t{0}, ~uint64_t{0}}};
            byte_set(all);
            return true;
        }
        case re2::kRegexpCharClass: {
            ByteSet set{};
            int members = 0;
            int only = 0;
            for (re2::CharClass::iterator it = re->cc()->begin(); it != re->cc()->end(); ++it) {
                for (int r = it->lo; r <= it->hi && r <= 0xFF; ++r) {
                    set.add(static_cast<uint8_t>(r));
                    only = r;
                    ++members;
                }
            }
            if (members == 0) {
                push(Op::kFail);
            } else if (members == 1) {
                push(Op::kByte, static_cast<uint8_t>(only));
            } else {
                byte_set(set);
            }
            return true;
        }
        case re2::kRegexpConcat:
            for (int i = 0; i < re->nsub(); ++i)
                if (!emit(re->sub()[i])) return false;
            return true;
        case re2::kRegexpAlternate: {
            std::vector<uint32_t> exits;
            for (int i = 0; i + 1 < re->nsub(); ++i) {
                const uint32_t split = push(Op::kSplit);
                if (!emit(re->sub()[i])) return false;
                exits.push_back(push(Op::kJump));
                program_.insts[split].x = split + 1;
                program_.insts[split].y = here();
            }
            if (!emit(re->sub()[re->nsub() - 1])) return false;
            for (const uint32_t jump : exits) program_.insts[jump].x = here();
            return true;
        }
        case re2::kRegexpStar: {
            if (nullable(re->sub()[0])) return empty_ending_loop(re->sub()[0], greedy, true);
            const uint32_t loop = push(Op::kSplit);
            if (!emit(re->sub()[0])) return false;
            const uint32_t back = push(Op::kJump);
            program_.insts[back].x = loop;
            branch(loop, loop + 1, here(), greedy);
            return true;
        }
        case re2::kRegexpPlus: {
            if (nullable(re->sub()[0])) return empty_ending_loop(re->sub()[0], greedy, false);
            const uint32_t body = here();
            if (!emit(re->sub()[0])) return false;
            const uint32_t loop = push(Op::kSplit);
            branch(loop, body, here(), greedy);
            return true;
        }
        case re2::kRegexpQuest: {
            const uint32_t skip = push(Op::kSplit);
            if (!emit(re->sub()[0])) return false;
            branch(skip, skip + 1, here(), greedy);
            return true;
        }
        case re2::kRegexpCapture: {
            const uint32_t open = push(Op::kSave);
            program_.insts[open].y = 2 * static_cast<uint32_t>(re->cap());
            if (!emit(re->sub()[0])) return false;
            const uint32_t close = push(Op::kSave);
            program_.insts[close].y = 2 * static_cast<uint32_t>(re->cap()) + 1;
            return true;
        }
        case re2::kRegexpBeginText:
            push(Op::kAssert, static_cast<uint8_t>(Assert::kBeginText));
            return true;
        case re2::kRegexpEndText:
            push(Op::kAssert, static_cast<uint8_t>(Assert::kEndText));
            return true;
        case re2::kRegexpBeginLine:
            push(Op::kAssert, static_cast<uint8_t>(Assert::kBeginLine));
            return true;
        case re2::kRegexpEndLine:
            push(Op::kAssert, static_cast<uint8_t>(Assert::kEndLine));
            return true;
        case re2::kRegexpWordBoundary:
            push(Op::kAssert, static_cast<uint8_t>(Assert::kWordBoundary));
            return true;
        case re2::kRegexpNoWordBoundary:
            push(Op::kAssert, static_cast<uint8_t>(Assert::kNotWordBoundary));
            return true;
        default:
            // kRegexpRepeat is gone after Simplify(); kRegexpHaveMatch is RE2::Set only.
            return refuse("unsupported regular expression construct");
        }
    }

    // Appends an instruction whose successor is the one emitted after it.
    uint32_t push(Op op, uint8_t arg = 0) {
        const uint32_t index = here();
        program_.insts.push_back(Inst{static_cast<uint8_t>(op), arg, 0, index + 1, 0});
        return index;
    }

    uint32_t here() const { return static_cast<uint32_t>(program_.insts.size()); }
    const std::string& error() const { return error_; }

private:
    bool refuse(const char* message) {
        error_ = message;
        return false;
    }

    // A loop over a body that can match empty, with Perl's rule: an iteration
    // that matches empty ends the loop. The body is emitted twice. B0, entered
    // from the loop, has consumed nothing yet, and each of its byte steps goes on
    // in B1, the same code one byte later. B0's end leaves the loop (an empty
    // iteration); B1's end loops back. `star`: the loop may run no iterations.
    bool empty_ending_loop(Regexp* body, bool greedy, bool star) {
        const uint32_t entry = star ? push(Op::kSplit) : 0;
        const uint32_t b0 = here();
        if (!emit(body)) return too_large_if_full();
        const uint32_t leave = push(Op::kJump);
        const uint32_t b1 = here();
        if (!emit(body)) return too_large_if_full();
        // The same tree emits the same code; a different length is a bug here.
        if (here() - b1 != leave - b0) throw std::logic_error("tyran: a loop body's copies differ");
        const uint32_t loop = push(Op::kSplit);
        const uint32_t exit = here();
        for (uint32_t pc = b0; pc < leave; ++pc) {
            const Op op = static_cast<Op>(program_.insts[pc].op);
            if (op == Op::kByte || op == Op::kClass) program_.insts[pc].x += b1 - b0;
        }
        program_.insts[leave].x = exit;
        branch(loop, b0, exit, greedy);
        if (star) branch(entry, b0, exit, greedy);
        return true;
    }

    bool too_large_if_full() {
        if (here() >= kMaxInsts)
            error_ = "pattern too large: each loop whose body can match empty is compiled twice, "
                     "so nested ones double again";
        return false;
    }

    bool literal(int rune, bool fold) {
        if (rune < 0 || rune > 0xFF) return refuse("literal outside the byte range");
        if (fold && rune >= 'a' && rune <= 'z') {
            ByteSet set{};
            set.add(static_cast<uint8_t>(rune));
            set.add(static_cast<uint8_t>(rune - 'a' + 'A'));
            byte_set(set);
        } else {
            push(Op::kByte, static_cast<uint8_t>(rune));
        }
        return true;
    }

    void byte_set(const ByteSet& set) {
        const uint32_t index = push(Op::kClass);
        program_.insts[index].y = static_cast<uint32_t>(program_.classes.size());
        program_.classes.push_back(set);
    }

    // A two-way choice: greedy prefers `take`, lazy prefers `leave`.
    void branch(uint32_t split, uint32_t take, uint32_t leave, bool greedy) {
        program_.insts[split].x = greedy ? take : leave;
        program_.insts[split].y = greedy ? leave : take;
    }

    Program& program_;
    std::string error_;
};

bool parse_template(std::string_view text, Program& program, std::string& error) {
    program.has_template = true;
    const auto literal_byte = [&program](char c) {
        if (program.segments.empty() || program.segments.back().group != kLiteralSegment)
            program.segments.push_back(
                Segment{kLiteralSegment, static_cast<uint32_t>(program.literals.size()), 0});
        program.literals.push_back(c);
        ++program.segments.back().length;
    };
    for (size_t i = 0; i < text.size(); ++i) {
        if (text[i] != '\\') {
            literal_byte(text[i]);
            continue;
        }
        if (i + 1 == text.size()) {
            error = "the replacement ends with a lone backslash; write `\\\\` for a backslash";
            return false;
        }
        const char c = text[++i];
        if (c == '\\') {
            literal_byte('\\');
        } else if (c >= '0' && c <= '9') {
            const uint32_t group = static_cast<uint32_t>(c - '0');
            if (group > program.group_count) {
                error = std::string("the replacement refers to group \\") + c +
                        " but the pattern has only " + std::to_string(program.group_count) +
                        " capture group(s)";
                return false;
            }
            program.segments.push_back(Segment{group, 0, 0});
        } else {
            error = std::string("the replacement has an unknown escape `\\") + c +
                    "`; only \\0-\\9 and \\\\ are understood";
            return false;
        }
    }
    return true;
}

// Picks the execution tier from the shape of the whole pattern. The literal
// tier's needle goes at the front of `literals`, ahead of any template text.
void choose_tier(Regexp* re, Program& program) {
    const bool fold = (re->parse_flags() & Regexp::FoldCase) != 0;
    const bool greedy = (re->parse_flags() & Regexp::NonGreedy) == 0;
    if (!fold && (re->op() == re2::kRegexpLiteral || re->op() == re2::kRegexpLiteralString)) {
        const int count = re->op() == re2::kRegexpLiteral ? 1 : re->nrunes();
        for (int i = 0; i < count; ++i) {
            const int rune = re->op() == re2::kRegexpLiteral ? re->rune() : re->runes()[i];
            if (rune < 0 || rune > 0xFF) { // the emitter refuses this pattern
                program.literals.clear();
                return;
            }
            program.literals.push_back(static_cast<char>(rune));
        }
        program.tier = Tier::kLiteral;
        program.tier_arg = static_cast<uint32_t>(count);
    } else if (re->op() == re2::kRegexpCharClass) {
        program.tier = Tier::kClassRun;
    } else if (re->op() == re2::kRegexpPlus && greedy &&
               re->sub()[0]->op() == re2::kRegexpCharClass) {
        program.tier = Tier::kClassRun;
        program.tier_arg = 1;
    }
}

// The bytes `re` matches when it can only match one string; false otherwise.
// Zero-width assertions match the empty string, so they join their neighbours.
// A case-insensitive literal counts only with `folded`, and sets it.
bool exact_string(Regexp* re, std::string& out, bool* folded) {
    if ((re->parse_flags() & Regexp::FoldCase) != 0 &&
        (re->op() == re2::kRegexpLiteral || re->op() == re2::kRegexpLiteralString)) {
        if (folded == nullptr) return false;
        *folded = true;
    }
    switch (re->op()) {
    case re2::kRegexpLiteral:
        if (re->rune() > 0xFF) return false;
        out.push_back(static_cast<char>(re->rune()));
        return true;
    case re2::kRegexpLiteralString:
        for (int i = 0; i < re->nrunes(); ++i) {
            if (re->runes()[i] > 0xFF) return false;
            out.push_back(static_cast<char>(re->runes()[i]));
        }
        return true;
    case re2::kRegexpEmptyMatch:
    case re2::kRegexpBeginText:
    case re2::kRegexpEndText:
    case re2::kRegexpBeginLine:
    case re2::kRegexpEndLine:
    case re2::kRegexpWordBoundary:
    case re2::kRegexpNoWordBoundary:
        return true;
    case re2::kRegexpCapture:
        return exact_string(re->sub()[0], out, folded);
    case re2::kRegexpConcat:
        for (int i = 0; i < re->nsub(); ++i)
            if (!exact_string(re->sub()[i], out, folded)) return false;
        return true;
    default:
        return false;
    }
}

std::string lower_case(std::string text) {
    for (char& c : text)
        if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
    return text;
}

// The most bytes `re` can match, or -1 when there is no limit.
int max_width(Regexp* re) {
    switch (re->op()) {
    case re2::kRegexpLiteral:
    case re2::kRegexpCharClass:
    case re2::kRegexpAnyChar:
    case re2::kRegexpAnyByte:
        return 1;
    case re2::kRegexpLiteralString:
        return re->nrunes();
    case re2::kRegexpEmptyMatch:
    case re2::kRegexpBeginLine:
    case re2::kRegexpEndLine:
    case re2::kRegexpWordBoundary:
    case re2::kRegexpNoWordBoundary:
    case re2::kRegexpBeginText:
    case re2::kRegexpEndText:
        return 0;
    case re2::kRegexpCapture:
    case re2::kRegexpQuest:
        return max_width(re->sub()[0]);
    case re2::kRegexpConcat:
    case re2::kRegexpAlternate: {
        int width = 0;
        for (int i = 0; i < re->nsub(); ++i) {
            const int sub = max_width(re->sub()[i]);
            if (sub < 0) return -1;
            width = re->op() == re2::kRegexpConcat ? width + sub : std::max(width, sub);
        }
        return width;
    }
    default:
        return -1;
    }
}

// The longest byte string every match of `re` contains (empty when none is known).
// `lead`: the most bytes a match can have before it, or -1 when there is no limit.
// shortcut: an alternation contributes nothing, even when its branches share a
// literal; extend if alternations of literals turn out to be common.
std::string required_literal(Regexp* re, bool* folded, int& lead) {
    std::string whole;
    lead = 0;
    if (exact_string(re, whole, folded)) return whole;
    switch (re->op()) {
    case re2::kRegexpCapture:
    case re2::kRegexpPlus:
        return required_literal(re->sub()[0], folded, lead);
    case re2::kRegexpConcat: {
        std::string best;
        std::string run;
        int before = 0; // the most bytes ahead of `run`, or of the next part when it is empty
        for (int i = 0; i < re->nsub(); ++i) {
            std::string piece;
            if (exact_string(re->sub()[i], piece, folded)) {
                run += piece;
                if (run.size() > best.size()) {
                    best = run;
                    lead = before;
                }
                continue;
            }
            if (before >= 0) before += static_cast<int>(run.size());
            run.clear();
            int inner_lead;
            std::string inner = required_literal(re->sub()[i], folded, inner_lead);
            if (inner.size() > best.size()) {
                best = std::move(inner);
                lead = before < 0 || inner_lead < 0 ? -1 : before + inner_lead;
            }
            const int width = max_width(re->sub()[i]);
            before = before < 0 || width < 0 ? -1 : before + width;
        }
        return best;
    }
    default:
        return std::string();
    }
}

// The bytes 0..255 a class (or `.`) matches, as a count and the one byte left
// out when exactly one is.
int class_bytes(Regexp* re, int& missing) {
    bool in[256] = {};
    if (re->op() == re2::kRegexpAnyChar || re->op() == re2::kRegexpAnyByte) {
        std::fill(in, in + 256, true);
    } else if (re->op() == re2::kRegexpCharClass) {
        for (re2::CharClass::iterator it = re->cc()->begin(); it != re->cc()->end(); ++it)
            for (int r = it->lo; r <= it->hi && r <= 0xFF; ++r) in[r] = true;
    } else {
        return -1;
    }
    int count = 0;
    missing = -1;
    for (int b = 0; b < 256; ++b) {
        if (in[b]) ++count;
        else missing = b;
    }
    return count;
}

// A byte-range literal's bytes (lower case where it folds); false otherwise.
bool literal_bytes(Regexp* re, std::string& out) {
    if (re->op() == re2::kRegexpLiteral) {
        if (re->rune() > 0xFF) return false;
        out.push_back(static_cast<char>(re->rune()));
        return true;
    }
    if (re->op() != re2::kRegexpLiteralString) return false;
    for (int i = 0; i < re->nrunes(); ++i) {
        if (re->runes()[i] > 0xFF) return false;
        out.push_back(static_cast<char>(re->runes()[i]));
    }
    return true;
}

// The same, for a case-sensitive one only.
bool plain_literal(Regexp* re, std::string& out) {
    return (re->parse_flags() & Regexp::FoldCase) == 0 && literal_bytes(re, out);
}

void flatten(Regexp* re, std::vector<Regexp*>& out) {
    if (re->op() != re2::kRegexpConcat) {
        out.push_back(re);
        return;
    }
    for (int i = 0; i < re->nsub(); ++i) flatten(re->sub()[i], out);
}

// The step tier, when the pattern is `^` then plain literals, greedy optional
// literals and `([^X]+)` captures followed by X, ending in `$` or in a greedy
// `.*` / `.+` that reaches the end of the subject (lazy too, when `$` follows). Every step match then spans
// the whole subject. Leaves `program` alone and returns false otherwise.
bool build_steps(Regexp* re, Program& program) {
    std::vector<Regexp*> parts;
    flatten(re, parts);
    if (parts.size() < 2 || parts[0]->op() != re2::kRegexpBeginText) return false;
    size_t last = parts.size();
    const bool dollar = parts.back()->op() == re2::kRegexpEndText;
    if (dollar) --last;

    std::vector<Step> steps;
    std::string literals;
    auto add_literal = [&](StepKind kind, const std::string& bytes) {
        if (kind == StepKind::kLiteral && !steps.empty() &&
            static_cast<StepKind>(steps.back().kind) == StepKind::kLiteral &&
            steps.back().offset + steps.back().length == literals.size()) {
            steps.back().length += static_cast<uint32_t>(bytes.size());
        } else {
            steps.push_back(Step{static_cast<uint8_t>(kind), 0, 0, 0, 0,
                                 static_cast<uint32_t>(literals.size()),
                                 static_cast<uint32_t>(bytes.size())});
        }
        literals += bytes;
    };
    for (size_t i = 1; i < last; ++i) {
        Regexp* part = parts[i];
        const bool greedy = (part->parse_flags() & Regexp::NonGreedy) == 0;
        std::string bytes;
        int missing;
        if (plain_literal(part, bytes)) {
            add_literal(StepKind::kLiteral, bytes);
        } else if (part->op() == re2::kRegexpQuest && greedy &&
                   plain_literal(part->sub()[0], bytes)) {
            add_literal(StepKind::kOptional, bytes);
        } else if (part->op() == re2::kRegexpCapture &&
                   part->sub()[0]->op() == re2::kRegexpPlus &&
                   (part->sub()[0]->parse_flags() & Regexp::NonGreedy) == 0 &&
                   class_bytes(part->sub()[0]->sub()[0], missing) == 255) {
            steps.push_back(Step{static_cast<uint8_t>(StepKind::kCaptureUntil), 0,
                                 static_cast<uint8_t>(missing), 0,
                                 static_cast<uint32_t>(part->cap()), 0, 0});
        } else if (i + 1 == last && (greedy || dollar) &&
                   (part->op() == re2::kRegexpStar || part->op() == re2::kRegexpPlus)) {
            const int count = class_bytes(part->sub()[0], missing);
            const bool any = count == 256;
            if (!any && !(count == 255 && missing == '\n' && dollar)) return false;
            Step rest{static_cast<uint8_t>(StepKind::kRest), 0, 0, 0, 0, 0, 0};
            if (part->op() == re2::kRegexpStar) rest.flags |= kRestMayBeEmpty;
            if (!any) rest.flags |= kRestNoNewline;
            steps.push_back(rest);
        } else {
            return false;
        }
        if (steps.size() > kMaxSteps) return false;
    }
    if (steps.empty()) return false;
    // Without `$` only a rest step makes the match reach the end of the subject.
    if (!dollar && static_cast<StepKind>(steps.back().kind) != StepKind::kRest) return false;
    for (size_t i = 0; i < steps.size(); ++i) {
        if (static_cast<StepKind>(steps[i].kind) != StepKind::kCaptureUntil) continue;
        if (i + 1 >= steps.size() ||
            static_cast<StepKind>(steps[i + 1].kind) != StepKind::kLiteral ||
            static_cast<uint8_t>(literals[steps[i + 1].offset]) != steps[i].byte)
            return false;
    }
    program.tier = Tier::kSteps;
    program.steps = std::move(steps);
    program.literals = std::move(literals);
    return true;
}

// --- match-only tiers -------------------------------------------------------
// Both answer "is there a match?" and nothing more. They split the pattern at its
// outermost `^` / `$` only; an anchor anywhere else leaves it to the other tiers.

struct Anchored {
    std::vector<Regexp*> body; // the pattern between its outer anchors
    bool begin = false;
    bool end = false;
};

bool split_anchors(Regexp* re, Anchored& out) {
    std::vector<Regexp*> parts;
    flatten(re, parts);
    size_t lo = 0;
    size_t hi = parts.size();
    if (lo < hi && parts[lo]->op() == re2::kRegexpBeginText) {
        out.begin = true;
        ++lo;
    }
    if (lo < hi && parts[hi - 1]->op() == re2::kRegexpEndText) {
        // `$` alone (no `^`) is a bare anchor: leave it to the other tiers
        if (parts.size() == 1) return false;
        out.end = true;
        --hi;
    }
    out.body.assign(parts.begin() + static_cast<std::ptrdiff_t>(lo),
                    parts.begin() + static_cast<std::ptrdiff_t>(hi));
    return true;
}

// `.*` / `.+` where `.` excludes newline: '*', '+', or 0.
char line_gap(Regexp* re) {
    if (re->op() != re2::kRegexpStar && re->op() != re2::kRegexpPlus) return 0;
    int missing;
    if (class_bytes(re->sub()[0], missing) != 255 || missing != '\n') return 0;
    return re->op() == re2::kRegexpPlus ? '+' : '*';
}

// Literals joined by `.*` / `.+`, optionally anchored, as a literal_program.h
// op program (blob version 2). Every literal search stays inside one line: the
// gaps cannot cross a newline, so the walker runs per newline-free window.
bool build_literal_program(Regexp* re, std::string& out) {
    using namespace literal_program;
    Anchored a;
    if (!split_anchors(re, a) || a.body.empty()) return false;
    std::vector<std::string> segments;
    std::vector<char> gaps; // gaps[i] comes before segments[i + 1]
    bool expect_literal = true;
    for (Regexp* part : a.body) {
        std::string bytes;
        if (plain_literal(part, bytes)) {
            if (!expect_literal) return false;
            // The walker searches newline-free windows: a literal newline is never in one.
            if (bytes.find('\n') != std::string::npos) return false;
            segments.push_back(std::move(bytes));
            expect_literal = false;
        } else if (const char gap = line_gap(part)) {
            if (expect_literal) return false; // leading or doubled gap
            gaps.push_back(gap);
            expect_literal = true;
        } else {
            return false;
        }
    }
    if (segments.empty()) return false;
    // A trailing gap needs `$`: LMOP_TAIL_NO_NEWLINE relies on the window
    // already ending at a newline or the end of the text.
    const bool trailing_gap = expect_literal;
    if (trailing_gap && !a.end) return false;

    struct LOp {
        uint8_t type;
        uint32_t n;
        std::string bytes;
    };
    std::vector<LOp> ops;
    uint32_t tail_reserve = 0;
    for (size_t i = 0; i < segments.size(); ++i) {
        const bool last = i + 1 == segments.size();
        if (i > 0 && gaps[i - 1] == '+') ops.push_back({LMOP_SKIP, 1, {}});
        if (i == 0 && a.begin) {
            ops.push_back({LMOP_LIT, 0, segments[i]});
        } else if (last && a.end && !trailing_gap) {
            ops.push_back({LMOP_SUFFIX, 0, segments[i]});
            tail_reserve = static_cast<uint32_t>(segments[i].size());
        } else {
            ops.push_back({LMOP_SEARCH, 0, segments[i]});
        }
    }
    if (a.end) {
        if (trailing_gap && gaps.back() == '+') ops.push_back({LMOP_SKIP, 1, {}}); // `.+` takes a byte
        if (trailing_gap) ops.push_back({LMOP_TAIL_NO_NEWLINE, 0, {}});
        else if (segments.size() == 1 && a.begin) ops.push_back({LMOP_END, 0, {}});
        // otherwise the last op is already a terminal SUFFIX
    } else {
        ops.push_back({LMOP_ACCEPT, 0, {}});
    }
    if (ops.size() > 8 || tail_reserve > 0xFFFF) return false; // the walker's limits

    uint8_t flags = 0;
    if (a.begin) flags |= LFLAG_ANCHOR_START;
    if (a.end) flags |= LFLAG_ANCHOR_END;
    if (!gaps.empty()) flags |= LFLAG_LINE_DRIVER;
    out.clear();
    out.push_back(2);
    out.push_back(static_cast<char>(ops.size()));
    out.push_back(static_cast<char>(flags));
    out.push_back(0);
    out.push_back(static_cast<char>(tail_reserve & 0xFF));
    out.push_back(static_cast<char>(tail_reserve >> 8));
    const auto u32 = [&out](uint32_t v) {
        for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
    };
    for (const LOp& op : ops) {
        out.push_back(static_cast<char>(op.type));
        if (op.type == LMOP_LIT || op.type == LMOP_SEARCH || op.type == LMOP_SUFFIX) {
            u32(static_cast<uint32_t>(op.bytes.size()));
            out += op.bytes;
        } else if (op.type == LMOP_SKIP) {
            u32(op.n);
        }
    }
    return true;
}

// Thompson NFA: each state has epsilon edges and at most one byte-set edge.
struct Nfa {
    struct State {
        std::vector<uint32_t> eps;
        ByteSet bytes{};
        uint32_t target = 0xFFFFFFFFu;
        uint8_t look = 0; // an Assert: the epsilon edges are taken only where it holds
    };
    struct Fragment {
        uint32_t start;
        std::vector<uint32_t> accepts;
    };
    std::vector<State> states;
    bool reversed = false; // build the pattern backwards
    bool looks = false;    // take assertions

    uint32_t add() {
        states.emplace_back();
        return static_cast<uint32_t>(states.size() - 1);
    }
    Fragment bytes(const ByteSet& set) {
        const uint32_t from = add();
        const uint32_t to = add();
        states[from].bytes = set;
        states[from].target = to;
        return {from, {to}};
    }
    Fragment concat(Fragment a, Fragment b) {
        if (reversed) std::swap(a, b);
        for (uint32_t s : a.accepts) states[s].eps.push_back(b.start);
        return {a.start, std::move(b.accepts)};
    }
    Fragment alternate(Fragment a, Fragment b) {
        const uint32_t s = add();
        states[s].eps = {a.start, b.start};
        a.accepts.insert(a.accepts.end(), b.accepts.begin(), b.accepts.end());
        return {s, std::move(a.accepts)};
    }
    Fragment star(Fragment a) {
        const uint32_t s = add();
        states[s].eps.push_back(a.start);
        for (uint32_t x : a.accepts) states[x].eps.push_back(a.start);
        a.accepts.push_back(s);
        return {s, std::move(a.accepts)};
    }
    Fragment plus(Fragment a) {
        for (uint32_t x : a.accepts) states[x].eps.push_back(a.start);
        return a;
    }
    // A fresh entry: `a.start` may be a loop target inside `a` (`(?:x+a)?`), and
    // making it an exit would leave the fragment mid-match.
    Fragment quest(Fragment a) {
        const uint32_t s = add();
        states[s].eps.push_back(a.start);
        a.accepts.push_back(s);
        return {s, std::move(a.accepts)};
    }
};

// The Assert `re` is, as the walk meets it (backwards when `reversed`); 0 when it is not one.
uint8_t look_kind(Regexp* re, bool reversed) {
    const auto pick = [&](Assert forward, Assert backward) {
        return static_cast<uint8_t>(reversed ? backward : forward);
    };
    switch (re->op()) {
    case re2::kRegexpBeginText: return pick(Assert::kBeginText, Assert::kEndText);
    case re2::kRegexpEndText: return pick(Assert::kEndText, Assert::kBeginText);
    case re2::kRegexpBeginLine: return pick(Assert::kBeginLine, Assert::kEndLine);
    case re2::kRegexpEndLine: return pick(Assert::kEndLine, Assert::kBeginLine);
    case re2::kRegexpWordBoundary: return static_cast<uint8_t>(Assert::kWordBoundary);
    case re2::kRegexpNoWordBoundary: return static_cast<uint8_t>(Assert::kNotWordBoundary);
    default: return 0;
    }
}

// The NFA for `re`; false when the table tier does not take it (assertions unless
// nfa.looks, an empty class, or too many states).
bool build_fragment(Nfa& nfa, Regexp* re, Nfa::Fragment& out) {
    if (nfa.states.size() > kMaxInsts) return false;
    ByteSet set{};
    std::string bytes;
    switch (re->op()) {
    case re2::kRegexpEmptyMatch: {
        const uint32_t s = nfa.add();
        out = {s, {s}};
        return true;
    }
    case re2::kRegexpLiteral:
    case re2::kRegexpLiteralString: {
        const bool fold = (re->parse_flags() & Regexp::FoldCase) != 0;
        if (!literal_bytes(re, bytes) || bytes.empty()) return false;
        bool first = true;
        for (char c : bytes) {
            ByteSet one{};
            one.add(static_cast<uint8_t>(c));
            if (fold && c >= 'a' && c <= 'z') one.add(static_cast<uint8_t>(c - 'a' + 'A'));
            Nfa::Fragment f = nfa.bytes(one);
            out = first ? f : nfa.concat(out, f);
            first = false;
        }
        return true;
    }
    case re2::kRegexpCharClass:
    case re2::kRegexpAnyChar:
    case re2::kRegexpAnyByte: {
        int missing;
        if (class_bytes(re, missing) <= 0) return false;
        if (re->op() == re2::kRegexpCharClass) {
            for (re2::CharClass::iterator it = re->cc()->begin(); it != re->cc()->end(); ++it)
                for (int r = it->lo; r <= it->hi && r <= 0xFF; ++r) set.add(static_cast<uint8_t>(r));
        } else {
            for (int b = 0; b < 256; ++b) set.add(static_cast<uint8_t>(b));
        }
        out = nfa.bytes(set);
        return true;
    }
    case re2::kRegexpConcat:
    case re2::kRegexpAlternate: {
        if (re->nsub() == 0) return false;
        for (int i = 0; i < re->nsub(); ++i) {
            Nfa::Fragment f;
            if (!build_fragment(nfa, re->sub()[i], f)) return false;
            if (i == 0) out = std::move(f);
            else if (re->op() == re2::kRegexpConcat) out = nfa.concat(std::move(out), std::move(f));
            else out = nfa.alternate(std::move(out), std::move(f));
        }
        return true;
    }
    case re2::kRegexpStar:
    case re2::kRegexpPlus:
    case re2::kRegexpQuest: {
        Nfa::Fragment f;
        if (!build_fragment(nfa, re->sub()[0], f)) return false;
        out = re->op() == re2::kRegexpStar   ? nfa.star(std::move(f))
              : re->op() == re2::kRegexpPlus ? nfa.plus(std::move(f))
                                             : nfa.quest(std::move(f));
        return true;
    }
    case re2::kRegexpCapture: // RLIKE answers yes/no: a group is its contents
        return build_fragment(nfa, re->sub()[0], out);
    default: { // assertions, no-match
        const uint8_t look = look_kind(re, nfa.reversed);
        if (look == 0 || !nfa.looks) return false;
        const uint32_t s = nfa.add();
        const uint32_t t = nfa.add();
        nfa.states[s].look = look;
        nfa.states[s].eps.push_back(t);
        out = {s, {t}};
        return true;
    }
    }
}

// What a byte, or an end of the subject, is to an assertion.
constexpr uint8_t kSideOther = 0, kSideWord = 1, kSideNewline = 2, kSideEdge = 3;

uint8_t side_of(int b) {
    if (b == '\n') return kSideNewline;
    const bool word = (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_';
    return word ? kSideWord : kSideOther;
}

bool look_holds(uint8_t kind, uint8_t before, uint8_t after) {
    switch (static_cast<Assert>(kind)) {
    case Assert::kBeginText: return before == kSideEdge;
    case Assert::kEndText: return after == kSideEdge;
    case Assert::kBeginLine: return before == kSideEdge || before == kSideNewline;
    case Assert::kEndLine: return after == kSideEdge || after == kSideNewline;
    case Assert::kWordBoundary: return (before == kSideWord) != (after == kSideWord);
    case Assert::kNotWordBoundary: return (before == kSideWord) == (after == kSideWord);
    }
    return false;
}

// `before` as far as the assertions in `set` can tell, so that sets they treat alike
// are one state.
uint8_t side_seen(const Nfa& nfa, const std::vector<uint32_t>& set, uint8_t before) {
    bool word = false, line = false, text = false;
    for (uint32_t s : set) {
        const auto kind = static_cast<Assert>(nfa.states[s].look);
        word |= kind == Assert::kWordBoundary || kind == Assert::kNotWordBoundary;
        line |= kind == Assert::kBeginLine;
        text |= kind == Assert::kBeginText;
    }
    if (before == kSideWord) return word ? kSideWord : kSideOther;
    if (before == kSideEdge && !text) before = kSideNewline;
    if (before == kSideNewline && !line) return kSideOther;
    return before;
}

constexpr int32_t kNowhere = -1; // no match possible
constexpr int32_t kMatched = -2; // an assertion this byte settled completed a match

// The byte-DFA of an NFA (subset_construct).
struct Subsets {
    std::vector<std::vector<uint32_t>> sets; // each DFA state's NFA states
    std::vector<std::vector<int32_t>> next;  // its row: a state, kNowhere or kMatched
    std::vector<std::vector<uint32_t>> last; // its NFA states when the subject ends there
};

// The NFA from `start` as a byte-DFA, its states in the order they are found.
// False when it needs more than max_states. Bytes that no edge or assertion tells
// apart share a class, so a row takes one closure per class, at the class's first
// byte: the states are found in the same order as byte by byte, and the table is
// the same. An assertion waits in its state until the byte after it is known;
// `accepting` states reached that way make the byte's entry kMatched.
bool subset_construct(const Nfa& nfa, uint32_t start, size_t max_states,
                      const std::vector<uint8_t>& accepting, Subsets& out) {
    bool looks = false;
    std::array<uint16_t, 256> cls{};
    int16_t classes = 1;
    const auto split = [&](const auto& has) {
        std::array<int16_t, 512> to; // (class, whether `has` it) -> new class
        to.fill(-1);
        classes = 0;
        for (int b = 0; b < 256; ++b) {
            const int key = 2 * cls[b] + has(b);
            if (to[key] < 0) to[key] = classes++;
            cls[b] = static_cast<uint16_t>(to[key]);
        }
    };
    for (const Nfa::State& st : nfa.states) {
        looks |= st.look != 0;
        if (st.target != 0xFFFFFFFFu) split([&](int b) { return st.bytes.has(static_cast<uint8_t>(b)); });
    }
    if (looks)
        for (uint8_t side : {kSideWord, kSideNewline}) split([&](int b) { return side_of(b) == side; });

    std::vector<uint32_t> mark(nfa.states.size(), 0), stack;
    uint32_t generation = 0;
    // In place, sorted. `passes` says which assertions hold.
    const auto closure = [&](std::vector<uint32_t>& seed, const auto& passes) {
        ++generation;
        stack = seed;
        for (uint32_t s : seed) mark[s] = generation;
        while (!stack.empty()) {
            const uint32_t s = stack.back();
            stack.pop_back();
            const uint8_t look = nfa.states[s].look;
            if (look != 0 && !passes(look)) continue;
            for (uint32_t t : nfa.states[s].eps)
                if (mark[t] != generation) {
                    mark[t] = generation;
                    seed.push_back(t);
                    stack.push_back(t);
                }
        }
        std::sort(seed.begin(), seed.end());
    };

    const auto none = [](uint8_t) { return false; };
    const auto between = [](uint8_t before, uint8_t after) {
        return [=](uint8_t look) { return look_holds(look, before, after); };
    };
    // One assertion can wait behind another (`\b^`): look through them all.
    const auto side_for = [&](std::vector<uint32_t> set, uint8_t before) {
        if (looks) closure(set, [](uint8_t) { return true; });
        return side_seen(nfa, set, before);
    };

    std::map<std::pair<std::vector<uint32_t>, uint8_t>, uint32_t> index;
    std::vector<uint8_t> sides; // each state's side_seen
    out = Subsets{};
    out.sets.assign(1, {start});
    closure(out.sets[0], none);
    sides.push_back(side_for(out.sets[0], kSideEdge));
    index.emplace(std::pair(out.sets[0], sides[0]), 0);
    std::array<int32_t, 256> by_class;
    for (size_t d = 0; d < out.sets.size(); ++d) {
        std::vector<int32_t> row(256, kNowhere);
        by_class.fill(-3); // -3: class not seen in this row yet
        std::vector<uint32_t> here = out.sets[d];
        for (int b = 0; b < 256; ++b) {
            int32_t& to = by_class[cls[b]];
            if (to == -3) {
                to = kNowhere;
                if (looks) {
                    here = out.sets[d];
                    closure(here, between(sides[d], side_of(b)));
                }
                std::vector<uint32_t> set;
                for (uint32_t s : here) {
                    if (looks && accepting[s]) to = kMatched;
                    if (nfa.states[s].target != 0xFFFFFFFFu && nfa.states[s].bytes.has(static_cast<uint8_t>(b)))
                        set.push_back(nfa.states[s].target);
                }
                if (to != kMatched && !set.empty()) {
                    closure(set, none);
                    const uint8_t side = side_for(set, side_of(b));
                    auto key = std::pair(std::move(set), side);
                    auto found = index.find(key);
                    if (found == index.end()) {
                        if (out.sets.size() >= max_states) return false;
                        out.sets.push_back(key.first);
                        sides.push_back(side);
                        found = index.emplace(std::move(key), static_cast<uint32_t>(out.sets.size() - 1)).first;
                    }
                    to = static_cast<int32_t>(found->second);
                }
            }
            row[b] = to;
        }
        out.next.push_back(std::move(row));
        here = out.sets[d];
        if (looks) closure(here, between(sides[d], kSideEdge));
        out.last.push_back(std::move(here));
    }
    return true;
}

constexpr size_t kMaxTableStates = 512;

// Whether a walk can run on and on over ordinary bytes: following each state's
// target for most bytes comes back to a state already seen.
bool runs_on(const std::vector<std::vector<int32_t>>& next) {
    std::vector<uint8_t> seen(next.size(), 0);
    for (int32_t state = 0; state >= 0;) {
        if (seen[state]) return true;
        seen[state] = 1;
        std::map<int32_t, int> bytes_to;
        for (const int32_t to : next[state]) ++bytes_to[to];
        int32_t most = -1;
        for (const auto& [to, bytes] : bytes_to)
            if (bytes >= 128) most = to;
        state = most;
    }
    return false;
}

// The pattern as a byte-DFA transition table (table_walk.h, blob version 3), or,
// `reversed`, the table of an `x$` pattern backwards. `long_walk` is runs_on. Assertions
// inside the pattern are refused unless `looks`.
bool build_table(Regexp* re, bool reversed, bool looks, std::string& out, bool& long_walk) {
    Anchored a;
    if (!split_anchors(re, a)) return false;
    Nfa nfa;
    nfa.looks = looks;
    if (reversed) {
        if (a.begin || !a.end || a.body.empty()) return false;
        nfa.reversed = true;
        std::swap(a.begin, a.end);
    }
    Nfa::Fragment pattern;
    if (a.body.empty()) { // only anchors: `^`, `^$`
        const uint32_t s = nfa.add();
        pattern = {s, {s}};
    } else {
        for (size_t i = 0; i < a.body.size(); ++i) {
            Nfa::Fragment f;
            if (!build_fragment(nfa, a.body[i], f)) return false;
            pattern = i == 0 ? std::move(f) : nfa.concat(std::move(pattern), std::move(f));
        }
    }
    uint32_t start = pattern.start;
    if (!a.begin) { // search anywhere: a state on every byte that keeps re-entering
        const uint32_t search = nfa.add();
        nfa.states[search].eps.push_back(start);
        for (int b = 0; b < 256; ++b) nfa.states[search].bytes.add(static_cast<uint8_t>(b));
        nfa.states[search].target = search;
        start = search;
    }
    std::vector<uint8_t> accepting(nfa.states.size(), 0);
    for (uint32_t s : pattern.accepts) accepting[s] = 1;

    // With assertions a match is also known one byte late (kMatched), or only at the end.
    looks = std::any_of(nfa.states.begin(), nfa.states.end(), [](const Nfa::State& s) { return s.look != 0; });
    Subsets dfa;
    // Pinned to the end, a match counts only there: nothing settles early.
    if (!subset_construct(nfa, start, kMaxTableStates,
                          a.end ? std::vector<uint8_t>(nfa.states.size(), 0) : accepting, dfa))
        return false;
    const std::vector<std::vector<int32_t>>& next = dfa.next;
    long_walk = runs_on(next);
    const size_t count = dfa.sets.size();
    std::vector<uint8_t> accepts(count, 0), accepts_last(count, 0);
    for (size_t d = 0; d < count; ++d) {
        for (uint32_t s : dfa.sets[d]) accepts[d] |= accepting[s];
        for (uint32_t s : dfa.last[d]) accepts_last[d] |= accepting[s];
    }

    // A state that maps to itself on every byte but up to 3 lets the walk jump
    // to the next of those bytes.
    std::vector<std::vector<uint8_t>> escapes(count);
    std::vector<uint8_t> accelerated(count, 0);
    for (size_t d = 0; d < count; ++d) {
        for (int b = 0; b < 256; ++b)
            if (next[d][b] != static_cast<int32_t>(d)) escapes[d].push_back(static_cast<uint8_t>(b));
        accelerated[d] = escapes[d].size() <= 3;
    }

    // The prefilter pays only when the start state is not anchored (dead on
    // fewer than half the bytes): an anchored start rejects on its first byte.
    int start_dead = 0;
    for (int b = 0; b < 256; ++b) start_dead += next[0][b] == kNowhere;
    // With any case-insensitive part the whole literal is looked for in either case:
    // that rejects fewer rows than it might, never a match.
    bool folded = false;
    int lead;
    std::string literal = required_literal(re, &folded, lead);
    if (folded) literal = lower_case(std::move(literal));
    if (literal.size() < 2 || start_dead >= 128) literal.clear();
    if (literal.size() > 255) literal.resize(255);
    // When a match can begin only so far before its literal, a state with no match under way
    // (it holds what the start does) jumps to the next one. With assertions the byte before
    // a match matters too: only when the literal itself is its front.
    const bool seeks = !literal.empty() && !reversed && !a.begin && lead >= 0 && lead <= (looks ? 0 : 255);
    std::vector<uint8_t> idle(count, 0);
    for (size_t d = 0; seeks && d < count; ++d) {
        idle[d] = dfa.sets[d] == dfa.sets[0];
        accelerated[d] |= idle[d];
    }

    out.clear();
    out.push_back(3);
    out.push_back(static_cast<char>((a.begin ? 1 : 0) | (a.end || looks ? 2 : 0) | (accelerated[0] && !idle[0] && !reversed ? 4 : 0) |
                                    (reversed ? 8 : 0) | (folded ? 16 : 0) | (seeks && looks ? 32 : 0)));
    out.push_back(static_cast<char>(count & 0xFF));
    out.push_back(static_cast<char>(count >> 8));
    out.push_back(static_cast<char>(literal.size()));
    out.push_back(static_cast<char>(seeks ? lead : 0));
    out += literal;
    if (out.size() & 1) out.push_back(0);
    for (size_t d = 0; d < count; ++d) {
        const size_t n = accelerated[d] && !idle[d] ? escapes[d].size() : 0;
        out.push_back(static_cast<char>(idle[d] ? table::kFindLiteral : n));
        for (size_t i = 0; i < 3; ++i) out.push_back(i < n ? static_cast<char>(escapes[d][i]) : 0);
    }
    std::string bitmap((count + 7) / 8, '\0');
    for (size_t d = 0; d < count; ++d)
        if (accepts_last[d]) bitmap[d >> 3] = static_cast<char>(bitmap[d >> 3] | (1 << (d & 7)));
    if (bitmap.size() & 1) bitmap.push_back(0);
    out += bitmap;
    for (size_t d = 0; d < count; ++d)
        for (int b = 0; b < 256; ++b) {
            const int32_t to = next[d][b];
            uint16_t entry = to == kMatched ? 0x8000 : 0xFFFF;
            if (to >= 0) {
                entry = static_cast<uint16_t>(to);
                if (accepts[to] && !a.end) entry |= 0x8000;
                if (accelerated[to]) entry |= 0x4000;
            }
            out.push_back(static_cast<char>(entry & 0xFF));
            out.push_back(static_cast<char>(entry >> 8));
        }
    return true;
}

// Whether an `x$` pattern ends in `.*` / `.+`, with or without newlines. `fixed_front`:
// all before it is plain text (`\?.*$`), so the first place that text occurs is the match.
// Not with a captured tail: the forward search finds that group on its way.
bool open_tail(Regexp* re, bool& fixed_front) {
    fixed_front = false;
    Anchored a;
    if (!split_anchors(re, a) || a.body.empty()) return false;
    Regexp* tail = a.body.back();
    while (tail->op() == re2::kRegexpCapture) tail = tail->sub()[0];
    if (tail->op() != re2::kRegexpStar && tail->op() != re2::kRegexpPlus) return false;
    int missing;
    const int count = class_bytes(tail->sub()[0], missing);
    if (count != 256 && !(count == 255 && missing == '\n')) return false;
    fixed_front = tail == a.body.back();
    std::string unused;
    for (size_t i = 0; i + 1 < a.body.size(); ++i) fixed_front &= literal_bytes(a.body[i], unused);
    return true;
}

// The table RLIKE walks. `x$` is settled by the subject's last bytes, so it is walked
// from the end - unless its tail takes anything (`.*$`): the end then says nothing.
bool build_table(Regexp* re, std::string& out) {
    std::string back;
    bool back_long = false, unused = false;
    const bool has_back = build_table(re, true, true, back, back_long);
    bool fixed_front;
    if (has_back && !open_tail(re, fixed_front)) {
        out = std::move(back);
        return true;
    }
    if (build_table(re, false, true, out, unused)) return true;
    out = std::move(back);
    return has_back;
}

// Several patterns as ONE byte-DFA whose states carry a mask of the patterns
// they accept (set_walk.h, blob version 4). The NFA and subset construction
// are build_table's; only the accept differs. Every pattern is whole-subject:
// its outer `^`/`$`, if written, change nothing.
bool build_set(const std::vector<Regexp*>& patterns, std::string& out, std::string& error) {
    Nfa nfa;
    const uint32_t start = nfa.add();
    std::vector<std::pair<uint32_t, uint32_t>> tagged; // (NFA accept state, pattern bit)
    for (size_t i = 0; i < patterns.size(); ++i) {
        Anchored a;
        bool ok = split_anchors(patterns[i], a);
        Nfa::Fragment pattern;
        if (ok && a.body.empty()) {
            const uint32_t s = nfa.add();
            pattern = {s, {s}};
        }
        for (size_t j = 0; ok && j < a.body.size(); ++j) {
            Nfa::Fragment f;
            ok = build_fragment(nfa, a.body[j], f);
            if (ok) pattern = j == 0 ? std::move(f) : nfa.concat(std::move(pattern), std::move(f));
        }
        if (!ok) {
            error = "pattern " + std::to_string(i) +
                    " cannot be part of a set: sets take no assertions other than an outer ^ and $";
            return false;
        }
        nfa.states[start].eps.push_back(pattern.start);
        for (uint32_t s : pattern.accepts) tagged.emplace_back(s, uint32_t{1} << i);
    }
    std::vector<uint32_t> accepting(nfa.states.size(), 0);
    for (const auto& [state, bit] : tagged) accepting[state] |= bit;

    Subsets dfa;
    if (!subset_construct(nfa, start, set::kMaxSetStates, {}, dfa)) {
        error = "the pattern set needs more than " + std::to_string(set::kMaxSetStates) + " states";
        return false;
    }

    const size_t count = dfa.sets.size();
    out.clear();
    out.push_back(static_cast<char>(set::kVersion));
    out.push_back(static_cast<char>(patterns.size()));
    out.push_back(static_cast<char>(count & 0xFF));
    out.push_back(static_cast<char>(count >> 8));
    for (size_t d = 0; d < count; ++d) {
        uint32_t mask = 0;
        for (uint32_t s : dfa.sets[d]) mask |= accepting[s];
        for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>((mask >> (8 * i)) & 0xFF));
    }
    for (size_t d = 0; d < count; ++d)
        for (int b = 0; b < 256; ++b) {
            const int32_t to = dfa.next[d][b];
            const uint16_t entry = to < 0 ? set::kDead : static_cast<uint16_t>(to);
            out.push_back(static_cast<char>(entry & 0xFF));
            out.push_back(static_cast<char>(entry >> 8));
        }
    return true;
}

bool compile_program(std::string_view pattern, const std::string_view* replacement,
                     bool match_only, std::string& blob, std::string& error) {
    if (non_ascii_in_class(pattern)) {
        error = "a non-ASCII character inside [...] is not supported: patterns match bytes, "
                "and that character is more than one byte";
        return false;
    }
    // shortcut: `(?i)` over `\xNN` escapes above 0x7F folds as Latin-1 (RE2's
    // parser does it); refuse those too if anyone meets it.
    if (sets_fold_case(pattern) && has_non_ascii(pattern)) {
        error = "case-insensitive matching `(?i)` is ASCII-only and this pattern has non-ASCII "
                "characters";
        return false;
    }

    // Perl syntax over bytes. No UnicodeGroups: \p{...} has no meaning over bytes.
    const auto flags = static_cast<Regexp::ParseFlags>(
        (Regexp::LikePerl & ~Regexp::UnicodeGroups) | Regexp::Latin1);
    re2::RegexpStatus status;
    Regexp* parsed = Regexp::Parse(re2::StringPiece(pattern.data(), pattern.size()), flags, &status);
    if (parsed == nullptr) {
        error = "invalid regular expression: " + status.Text();
        return false;
    }
    // Groups are counted on the parsed tree, as RE2 counts them: Simplify copies a
    // group under a counted repeat (`(x){1,3}`) and drops one under `{0}`, but every
    // copy keeps its parse-time number, which is what the emitter's slots use.
    const int group_count = parsed->NumCaptures();
    Regexp* simplified = parsed->Simplify();
    parsed->Decref();
    if (simplified == nullptr) {
        error = "invalid regular expression: could not be simplified";
        return false;
    }

    Program program;
    program.group_count = static_cast<uint32_t>(group_count);
    program.anchored_start =
        simplified->op() == re2::kRegexpBeginText ||
        (simplified->op() == re2::kRegexpConcat && simplified->nsub() > 0 &&
         simplified->sub()[0]->op() == re2::kRegexpBeginText);

    choose_tier(simplified, program);
    if (program.tier == Tier::kGeneral) build_steps(simplified, program);
    if (program.tier == Tier::kGeneral) {
        int unused_lead;
        program.literals = required_literal(simplified, nullptr, unused_lead);
        if (program.literals.empty()) {
            std::string either = required_literal(simplified, &program.prefilter_folded, unused_lead);
            if (either.size() >= 2) program.literals = lower_case(std::move(either));
            else program.prefilter_folded = false;
        }
        program.prefilter_len = static_cast<uint32_t>(program.literals.size());
        std::string unused;
        bool fixed_front;
        program.from_end = build_table(simplified, true, false, unused, program.long_tail) &&
                           (!open_tail(simplified, fixed_front) || fixed_front);
    }

    // RLIKE prefers the literal program, then the table, as the walkers it
    // inherited them from did; patterns neither takes keep the tier above.
    Tier walk_tier = Tier::kGeneral;
    std::string walk;
    if (match_only) {
        if (build_literal_program(simplified, walk)) walk_tier = Tier::kLiteralProgram;
        else if (build_table(simplified, walk)) walk_tier = Tier::kTable;
    }

    Emitter emitter(program);
    emitter.push(Op::kSave); // slot 0: start of the whole match
    const bool emitted = emitter.emit(simplified);
    simplified->Decref();
    if (!emitted) {
        error = emitter.error();
        return false;
    }
    program.insts[emitter.push(Op::kSave)].y = 1;
    const uint32_t match = emitter.push(Op::kMatch);
    program.insts[match].x = 0;

    if (program.insts.size() > kMaxInsts ||
        program.insts.size() * 2 * (uint64_t{program.group_count} + 1) > kMaxThreadSlots) {
        error = "pattern too large";
        return false;
    }
    // The class-run tier reads classes[0]; a one-member class was emitted as a byte.
    if (program.tier == Tier::kClassRun && program.classes.size() != 1) {
        program.tier = Tier::kGeneral;
        program.tier_arg = 0;
    }
    if (replacement != nullptr && !parse_template(*replacement, program, error)) return false;
    if (walk_tier != Tier::kGeneral) {
        program.tier = walk_tier;
        program.tier_arg = 0;
        program.steps.clear();
        program.walk = std::move(walk);
    }

    blob = serialize(program);
    return true;
}

} // namespace

bool compile(std::string_view pattern, const std::string_view* replacement, std::string& blob,
             std::string& error) {
    return compile_program(pattern, replacement, false, blob, error);
}

bool compile_for_match(std::string_view pattern, std::string& blob, std::string& error) {
    return compile_program(pattern, nullptr, true, blob, error);
}

bool compile_set(const std::vector<std::string_view>& patterns, std::string& blob,
                 std::string& error) {
    if (patterns.empty() || patterns.size() > set::kMaxPatterns) {
        error = "a pattern set holds 1 to " + std::to_string(set::kMaxPatterns) + " patterns";
        return false;
    }
    const auto flags = static_cast<Regexp::ParseFlags>(
        (Regexp::LikePerl & ~Regexp::UnicodeGroups) | Regexp::Latin1);
    std::vector<Regexp*> parsed;
    const auto release = [&parsed]() {
        for (Regexp* re : parsed) re->Decref();
    };
    for (size_t i = 0; i < patterns.size(); ++i) {
        const std::string_view pattern = patterns[i];
        if (non_ascii_in_class(pattern) || has_non_ascii(pattern)) {
            error = "pattern " + std::to_string(i) +
                    ": sets take ASCII patterns only (patterns match bytes)";
            release();
            return false;
        }
        re2::RegexpStatus status;
        Regexp* re = Regexp::Parse(re2::StringPiece(pattern.data(), pattern.size()), flags, &status);
        if (re == nullptr) {
            error = "pattern " + std::to_string(i) + ": invalid regular expression: " + status.Text();
            release();
            return false;
        }
        Regexp* simplified = re->Simplify();
        re->Decref();
        if (simplified == nullptr) {
            error = "pattern " + std::to_string(i) + ": could not be simplified";
            release();
            return false;
        }
        parsed.push_back(simplified);
    }
    const bool ok = build_set(parsed, blob, error);
    release();
    return ok;
}

} // namespace tyran
