#include "tyran/matcher.h"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <stdexcept>
#include <string_view>

// The step tier compares literals as little-endian words.
#if defined(__BYTE_ORDER__) && (__BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__)
#error "tyran's matcher assumes a little-endian host"
#endif

namespace tyran {

namespace {

constexpr uint32_t kNoSlot = 0xFFFFFFFFu;
// A lazy DFA transition: the target state's id, and flags.
constexpr uint32_t kUnbuilt = 0xFFFFFFFFu;
constexpr uint32_t kHit = 0x80000000u;  // the closure before this byte matched (reverse: may begin)
constexpr uint32_t kDead = 0x40000000u; // no thread survives this byte
constexpr uint32_t kIdle = 0x20000000u; // forward: only a fresh start survives; skip ahead
constexpr uint32_t kFlags = kHit | kDead | kIdle;
constexpr uint32_t kUnknown = 0xFFFFFFFFu;
// The byte classes the DFAs carry. kClassEdge is "no byte": before offset 0 or
// at the end.
constexpr uint8_t kClassOther = 0;
constexpr uint8_t kClassWord = 1;
constexpr uint8_t kClassNewline = 2;
constexpr uint8_t kClassEdge = 3;
// Bounds each lazy DFA's memory (up to 1 KiB of transitions per state). A DFA that
// fills it drops every state and goes on from the one it was building, as RE2
// resets its cache; at worst one state is built per byte.
constexpr size_t kMaxDfaStates = 4096;
// A DFA past this many states starts over, at the next find, with rows by byte class: they
// cost a lookup per byte (about 15%), but 1 KiB rows no longer fit the cache.
constexpr size_t kMaxWideStates = 512;
// find_backtrack's bitmap, in bits (RE2's BitState uses the same bound): 32 KiB.
constexpr size_t kBitStateBits = 256 * 1024;
// A one-pass program with more nodes keeps BitState: bounds the table at
// nodes x byte classes x 4 bytes (256 KiB at worst).
constexpr size_t kMaxOnePassNodes = 256;
// find_leading: past this many bytes in walks that fail, the DFAs take over, which read
// each byte once however many walks would overlap.
constexpr size_t kMaxFailedWalk = 256;
constexpr uint32_t kRunsOn = 1u << 29; // with kPlainMove: the byte stays in a node that at most 3 bytes leave
constexpr uint32_t kPlainMove = 1u << 30; // onepass_table_: the rest is the next node, not an action

// A compiled program always reports from <= begin <= end <= length and saves a
// group's start before its end. A decoded blob is only checked for layout (the
// paths through its instructions are not), so the consumers of a match check
// it: otherwise replace_all appends a wrapped length and count walks backwards.
void check_span(size_t from, size_t begin, size_t end, size_t length) {
    if (begin < from || end < begin || end > length)
        throw std::runtime_error("tyran: malformed program: impossible match bounds");
}

inline bool is_word(uint8_t c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
}

inline bool holds(uint8_t kind, const uint8_t* subject, size_t length, size_t pos) {
    switch (static_cast<Assert>(kind)) {
    case Assert::kBeginText:
        return pos == 0;
    case Assert::kEndText:
        return pos == length;
    case Assert::kBeginLine:
        return pos == 0 || subject[pos - 1] == '\n';
    case Assert::kEndLine:
        return pos == length || subject[pos] == '\n';
    case Assert::kWordBoundary:
    case Assert::kNotWordBoundary: {
        const bool before = pos > 0 && is_word(subject[pos - 1]);
        const bool after = pos < length && is_word(subject[pos]);
        return (before != after) == (static_cast<Assert>(kind) == Assert::kWordBoundary);
    }
    }
    return false;
}

// An assertion between a byte of class `before` and one of class `after`.
inline bool holds_between(uint8_t kind, uint8_t before, uint8_t after) {
    switch (static_cast<Assert>(kind)) {
    case Assert::kBeginText:
        return before == kClassEdge;
    case Assert::kEndText:
        return after == kClassEdge;
    case Assert::kBeginLine:
        return before == kClassEdge || before == kClassNewline;
    case Assert::kEndLine:
        return after == kClassEdge || after == kClassNewline;
    case Assert::kWordBoundary:
        return (before == kClassWord) != (after == kClassWord);
    case Assert::kNotWordBoundary:
        return (before == kClassWord) == (after == kClassWord);
    }
    return false;
}

// The lower-case letter whose two cases are all `set` has, or -1.
int either_case(const ByteSet& set) {
    for (int c = 'a'; c <= 'z'; ++c) {
        ByteSet both{};
        both.add(static_cast<uint8_t>(c));
        both.add(static_cast<uint8_t>(c - 'a' + 'A'));
        if (std::memcmp(both.words, set.words, sizeof(both.words)) == 0) return c;
    }
    return -1;
}

// From a one-pass node at most 3 bytes leave (`leaves`: how many, then which), the first
// position at or after `pos` that has one; `end` when there is none.
inline size_t leave_node(const int32_t* leaves, const uint8_t* subject, size_t end, size_t pos) {
    const auto* bytes = reinterpret_cast<const uint8_t*>(leaves);
    const uint8_t* hit = table::find_escape(subject + pos, subject + end, bytes + 1, bytes[0]);
    return hit == nullptr ? end : static_cast<size_t>(hit - subject);
}

inline bool consumes(const Program& program, const Inst& inst, uint8_t byte) {
    return static_cast<Op>(inst.op) == Op::kByte ? byte == inst.arg : program.classes[inst.y].has(byte);
}

} // namespace

Matcher::Matcher(const Program& program)
    : program_(program),
      find_fast_(program.tier != Tier::kGeneral || program.from_end || program.anchored_start) {
    const size_t count = program.insts.size();
    for (ThreadList& list : lists_) {
        list.pcs.resize(count);
        list.marks.assign(count, 0);
    }
    for (const Segment& segment : program.segments) {
        if (segment.group != kLiteralSegment && 2 * (segment.group + 1) > template_slots_)
            template_slots_ = 2 * (segment.group + 1);
    }
    if (program.tier == Tier::kSteps) {
        step_word_.assign(program.steps.size(), 0);
        step_mask_.assign(program.steps.size(), 0);
        for (size_t i = 0; i < program.steps.size(); ++i) {
            const Step& step = program.steps[i];
            if (step.length == 0 || step.length > 8) continue;
            for (uint32_t b = 0; b < step.length; ++b) {
                step_word_[i] |= uint64_t{static_cast<uint8_t>(program.literals[step.offset + b])}
                                 << (8 * b);
                step_mask_[i] |= uint64_t{0xFF} << (8 * b);
            }
        }
    }
    const auto* walk = reinterpret_cast<const uint8_t*>(program.walk.data());
    // decode() already validated both: a failure here is a bug, not bad input
    if (program.tier == Tier::kTable && !table::decode(walk, program.walk.size(), &table_))
        throw std::logic_error("tyran: table did not decode");
    if (program.tier == Tier::kLiteralProgram &&
        !literal_program::decode(walk, program.walk.size(), &literal_program_))
        throw std::logic_error("tyran: literal program did not decode");
    if (program.tier == Tier::kClassRun)
        for (int b = 0; b < 256; ++b)
            if (program.classes[0].has(static_cast<uint8_t>(b))) members_.add(static_cast<uint8_t>(b));
    if (program.tier != Tier::kGeneral) return;

    dfa_marks_.assign(count, 0);
    restart_pc_ = static_cast<uint32_t>(count);
    any_.kind = Dfa::Kind::kAny;
    ordered_.kind = Dfa::Kind::kOrdered;
    reverse_.kind = Dfa::Kind::kReverse;
    bool context = false; // \b, \B or a line anchor: the DFAs need the byte classes
    for (const Inst& inst : program.insts)
        if (static_cast<Op>(inst.op) == Op::kAssert &&
            inst.arg != static_cast<uint8_t>(Assert::kBeginText) &&
            inst.arg != static_cast<uint8_t>(Assert::kEndText))
            context = true;
    if (context)
        for (int b = 0; b < 256; ++b)
            class_[b] = b == '\n' ? kClassNewline : is_word(static_cast<uint8_t>(b)) ? kClassWord : kClassOther;

    // Split the byte classes by each instruction's set and by what the assertions see.
    const auto split = [this](const auto& key_of) {
        int16_t part[1024];
        std::fill(std::begin(part), std::end(part), int16_t{-1});
        uint32_t next = 0;
        for (int b = 0; b < 256; ++b) {
            int16_t& to = part[byte_class_[b] * 4 + key_of(b)];
            if (to < 0) to = static_cast<int16_t>(next++);
            byte_class_[b] = static_cast<uint8_t>(to);
        }
        byte_classes_ = next;
    };
    split([this](int b) { return class_[b]; });
    for (const ByteSet& set : program.classes)
        if (byte_classes_ < 256) split([&set](int b) { return int{set.has(static_cast<uint8_t>(b))}; });
    bool alone[256] = {};
    for (const Inst& inst : program.insts)
        if (static_cast<Op>(inst.op) == Op::kByte && !alone[inst.arg]) {
            alone[inst.arg] = true;
            split([&inst](int b) { return int{b == inst.arg}; });
        }
    while ((1u << byte_shift_) < byte_classes_) ++byte_shift_;

    // The bytes a match can begin with: every assertion taken as holding, so the
    // set can only be too large, never too small.
    std::vector<uint32_t> waiting;
    std::vector<uint32_t> stack{0};
    std::vector<uint8_t> seen(count, 0);
    bool nullable = false;
    while (!stack.empty()) {
        const uint32_t pc = stack.back();
        stack.pop_back();
        if (seen[pc]) continue;
        seen[pc] = 1;
        const Inst& inst = program.insts[pc];
        switch (static_cast<Op>(inst.op)) {
        case Op::kSplit:
            stack.push_back(inst.y);
            stack.push_back(inst.x);
            break;
        case Op::kJump:
        case Op::kSave:
        case Op::kAssert:
            stack.push_back(inst.x);
            break;
        case Op::kMatch:
            nullable = true;
            break;
        case Op::kByte:
            first_.add(inst.arg);
            break;
        case Op::kClass:
            for (int b = 0; b < 256; ++b)
                if (program.classes[inst.y].has(static_cast<uint8_t>(b))) first_.add(static_cast<uint8_t>(b));
            break;
        case Op::kFail:
            break;
        }
    }
    int members = 0;
    for (int b = 0; b < 256; ++b)
        if (first_.in[b]) {
            ++members;
            first_single_ = b;
        }
    if (members != 1) first_single_ = -1;
    can_skip_ = !nullable && members < 256;
    prefilter_ = program.prefilter_len != 0;
    // Anchored, a match is tried at 0 only: looking ahead for its text is wasted.
    if (!can_skip_ || program.anchored_start) return;

    // The longest run of fixed bytes among those every match begins with, one
    // instruction each up to the first choice (`[?&]text=`: "text=", one byte in).
    std::string run;
    bool folded = false; // the run has a letter in either case
    size_t at = 0; // bytes into the match
    uint32_t pc = 0;
    for (size_t steps = 0; steps < count; ++steps) {
        const Inst& inst = program.insts[pc];
        const Op op = static_cast<Op>(inst.op);
        const int letter = op == Op::kClass ? either_case(program.classes[inst.y]) : -1;
        if (op == Op::kByte || letter >= 0) {
            run.push_back(static_cast<char>(letter >= 0 ? letter : inst.arg));
            folded |= letter >= 0;
            ++at;
            if (run.size() > lead_.size()) {
                lead_ = run;
                lead_at_ = at - run.size();
                lead_folded_ = folded;
            }
        } else if (op == Op::kClass) {
            run.clear();
            folded = false;
            ++at;
        } else if (op != Op::kJump && op != Op::kSave && op != Op::kAssert) {
            break;
        }
        pc = inst.x;
    }
    if (lead_.size() < 2) lead_.clear();
    if (lead_folded_)
        for (char& c : lead_)
            if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
    // next_start looks for the prefilter's text already.
    if ((lead_folded_ == program.prefilter_folded &&
         lead_.find(program.literals.data(), 0, program.prefilter_len) != std::string::npos) ||
        (lead_.empty() && program.prefilter_len == 1 &&
         first_single_ == static_cast<uint8_t>(program.literals[0])))
        prefilter_ = false;
    // When every match also needs other text, the front alone is a weak sign of one.
    leads_ = !program.from_end && !prefilter_ && (!lead_.empty() || first_single_ >= 0);
    find_fast_ = find_fast_ || leads_;
}

// Where `text` (not empty) first occurs in subject[pos, length); `length` when it does not.
// `folded`: in either case, the text being lower case.
static size_t find_text(const uint8_t* subject, size_t length, size_t pos, const char* text, size_t size,
                        bool folded) {
    if (pos > length || length - pos < size) return length;
    const uint8_t* const from = subject + pos;
    const uint8_t* const limit = subject + (length - size) + 1;
    const auto* literal = reinterpret_cast<const uint8_t*>(text);
    const uint8_t* hit = folded ? literal_program::search_folded(from, limit, literal, static_cast<uint32_t>(size))
                                : literal_program::search_literal(from, limit, literal, static_cast<uint32_t>(size));
    return hit == nullptr ? length : static_cast<size_t>(hit - subject);
}

bool Matcher::prefilter_rejects(const uint8_t* subject, size_t length, size_t start) const {
    if (!prefilter_) return false;
    return find_text(subject, length, start, program_.literals.data(), program_.prefilter_len,
                     program_.prefilter_folded) == length;
}

size_t Matcher::next_start(const uint8_t* subject, size_t length, size_t pos) const {
    if (pos >= length) return length;
    if (!lead_.empty()) {
        const size_t hit = find_text(subject, length, pos + lead_at_, lead_.data(), lead_.size(), lead_folded_);
        return hit == length ? length : hit - lead_at_;
    }
    if (first_single_ >= 0) {
        const void* hit = std::memchr(subject + pos, first_single_, length - pos);
        return hit == nullptr ? length : static_cast<const uint8_t*>(hit) - subject;
    }
    return first_.find<true, 16>(subject, length, pos);
}

uint8_t Matcher::class_before(const uint8_t* subject, size_t pos) const {
    return pos == 0 ? kClassEdge : class_[subject[pos - 1]];
}

uint8_t Matcher::class_at(const uint8_t* subject, size_t length, size_t pos) const {
    return pos >= length ? kClassEdge : class_[subject[pos]];
}

int32_t Matcher::dfa_state(Dfa& dfa, std::vector<uint32_t>& kernel, uint8_t cls) {
    if (dfa.kind == Dfa::Kind::kOrdered) {
        // Priority order matters; a pc seen again is shadowed by its first sight.
        if (++dfa_generation_ == 0) {
            std::fill(dfa_marks_.begin(), dfa_marks_.end(), 0u);
            dfa_generation_ = 1;
        }
        size_t kept = 0;
        bool restart = false;
        for (const uint32_t pc : kernel) {
            if (pc == restart_pc_) {
                if (restart) continue;
                restart = true;
            } else {
                if (dfa_marks_[pc] == dfa_generation_) continue;
                dfa_marks_[pc] = dfa_generation_;
            }
            kernel[kept++] = pc;
        }
        kernel.resize(kept);
    } else {
        std::sort(kernel.begin(), kernel.end());
        kernel.erase(std::unique(kernel.begin(), kernel.end()), kernel.end());
    }
    dfa_key_.assign(1, static_cast<char>(cls));
    dfa_key_.append(reinterpret_cast<const char*>(kernel.data()), kernel.size() * sizeof(uint32_t));
    const auto known = dfa.index.find(dfa_key_);
    if (known != dfa.index.end()) return known->second;
    if (dfa.states.size() >= kMaxDfaStates) return -1;

    const int32_t id = static_cast<int32_t>(dfa.states.size());
    if (dfa.states.size() == kMaxWideStates) {
        dfa.outgrown = true;
        find_fast_ = true; // find's own path has no test for it
    }
    dfa.states.push_back({static_cast<uint32_t>(dfa.kernels.size()), static_cast<uint32_t>(kernel.size()), cls});
    dfa.kernels.insert(dfa.kernels.end(), kernel.begin(), kernel.end());
    for (int i = 0; i < 4; ++i) dfa.closures.push_back({kUnknown, 0, false});
    dfa.next.resize(dfa.next.size() + (dfa.compact ? size_t{1} << byte_shift_ : 256), kUnbuilt);
    dfa.index.emplace(dfa_key_, id);
    return id;
}

void Matcher::dfa_flush(Dfa& dfa) {
    dfa.states.clear();
    dfa.closures.clear();
    dfa.kernels.clear();
    dfa.waiting.clear();
    dfa.next.clear();
    dfa.index.clear();
    std::fill(std::begin(dfa.start), std::end(dfa.start), -1);
}

void Matcher::make_compact(Dfa& dfa) {
    if (dfa.compact) return;
    dfa_flush(dfa);
    dfa.compact = true;
}

void Matcher::build_reverse() {
    const uint32_t count = static_cast<uint32_t>(program_.insts.size());
    rev_eps_at_.assign(count + 1, 0);
    rev_consumers_at_.assign(count + 1, 0);
    // Two passes: count each pc's entries, then place them.
    for (int pass = 0; pass < 2; ++pass) {
        if (pass == 1) {
            for (uint32_t pc = 0; pc < count; ++pc) {
                rev_eps_at_[pc + 1] += rev_eps_at_[pc];
                rev_consumers_at_[pc + 1] += rev_consumers_at_[pc];
            }
            rev_eps_.resize(rev_eps_at_[count]);
            rev_consumers_.resize(rev_consumers_at_[count]);
        }
        std::vector<uint32_t> eps_fill(rev_eps_at_.begin(), rev_eps_at_.end() - 1);
        std::vector<uint32_t> consumer_fill(rev_consumers_at_.begin(), rev_consumers_at_.end() - 1);
        auto edge = [&](uint32_t to, uint32_t from, uint8_t kind) {
            if (pass == 0) ++rev_eps_at_[to + 1];
            else rev_eps_[eps_fill[to]++] = {from, kind};
        };
        for (uint32_t pc = 0; pc < count; ++pc) {
            const Inst& inst = program_.insts[pc];
            switch (static_cast<Op>(inst.op)) {
            case Op::kSplit:
                edge(inst.x, pc, 0);
                edge(inst.y, pc, 0);
                break;
            case Op::kJump:
            case Op::kSave:
                edge(inst.x, pc, 0);
                break;
            case Op::kAssert:
                edge(inst.x, pc, inst.arg);
                break;
            case Op::kByte:
            case Op::kClass:
                if (pass == 0) ++rev_consumers_at_[inst.x + 1];
                else rev_consumers_[consumer_fill[inst.x]++] = pc;
                break;
            case Op::kMatch:
                if (pass == 0) match_pcs_.push_back(pc);
                break;
            case Op::kFail:
                break;
            }
        }
    }
}

int32_t Matcher::dfa_start(Dfa& dfa, uint8_t cls) {
    if (dfa.start[cls] >= 0) return dfa.start[cls];
    if (dfa.kind == Dfa::Kind::kReverse && rev_eps_at_.empty()) build_reverse();
    switch (dfa.kind) {
    case Dfa::Kind::kAny:
        dfa_kernel_.assign(1, 0);
        break;
    case Dfa::Kind::kOrdered:
        dfa_kernel_.assign(1, program_.anchored_start ? 0 : restart_pc_);
        break;
    case Dfa::Kind::kReverse:
        dfa_kernel_ = match_pcs_;
        break;
    }
    int32_t id = dfa_state(dfa, dfa_kernel_, cls);
    if (id < 0) {
        dfa_flush(dfa);
        id = dfa_state(dfa, dfa_kernel_, cls);
    }
    dfa.start[cls] = id;
    return id;
}

// Everything the state's threads reach without consuming a byte, with the far
// side's class from the state and the near side's from `near`. Forward the
// waiting list is the byte-consuming pcs reached; for kOrdered it is in priority
// order, kRestart (a match beginning here, below every running thread) last if
// kept, and reaching kMatch cuts the rest. In reverse it is the pcs that reach a
// pc in the closure by consuming the byte behind it, and the hit is pc 0.
Matcher::Dfa::Closure Matcher::dfa_closure(Dfa& dfa, int32_t state, uint8_t near) {
    Dfa::Closure& cached = dfa.closures[size_t(state) * 4 + near];
    if (cached.waiting_begin != kUnknown) return cached;
    if (++dfa_generation_ == 0) {
        std::fill(dfa_marks_.begin(), dfa_marks_.end(), 0u);
        dfa_generation_ = 1;
    }
    const Dfa::State st = dfa.states[state];
    const uint8_t before = dfa.kind == Dfa::Kind::kReverse ? near : st.cls;
    const uint8_t after = dfa.kind == Dfa::Kind::kReverse ? st.cls : near;
    const Inst* insts = program_.insts.data();
    const size_t waiting_begin = dfa.waiting.size();
    bool hit = false;

    if (dfa.kind == Dfa::Kind::kReverse) {
        dfa_stack_.assign(dfa.kernels.begin() + st.kernel_begin,
                          dfa.kernels.begin() + st.kernel_begin + st.kernel_count);
        while (!dfa_stack_.empty()) {
            const uint32_t pc = dfa_stack_.back();
            dfa_stack_.pop_back();
            if (dfa_marks_[pc] == dfa_generation_) continue;
            dfa_marks_[pc] = dfa_generation_;
            if (pc == 0) hit = true;
            for (uint32_t i = rev_consumers_at_[pc]; i < rev_consumers_at_[pc + 1]; ++i)
                dfa.waiting.push_back(rev_consumers_[i]);
            for (uint32_t i = rev_eps_at_[pc]; i < rev_eps_at_[pc + 1]; ++i) {
                const auto [from, kind] = rev_eps_[i];
                if (kind == 0 || holds_between(kind, before, after)) dfa_stack_.push_back(from);
            }
        }
    } else {
        for (uint32_t k = 0; k < st.kernel_count && !hit; ++k) {
            const uint32_t entry = dfa.kernels[st.kernel_begin + k];
            dfa_stack_.assign(1, entry == restart_pc_ ? 0u : entry);
            while (!dfa_stack_.empty()) {
                const uint32_t pc = dfa_stack_.back();
                dfa_stack_.pop_back();
                if (dfa_marks_[pc] == dfa_generation_) continue;
                dfa_marks_[pc] = dfa_generation_;
                const Inst& inst = insts[pc];
                switch (static_cast<Op>(inst.op)) {
                case Op::kSplit:
                    dfa_stack_.push_back(inst.y);
                    dfa_stack_.push_back(inst.x);
                    break;
                case Op::kJump:
                case Op::kSave:
                    dfa_stack_.push_back(inst.x);
                    break;
                case Op::kAssert:
                    if (holds_between(inst.arg, before, after)) dfa_stack_.push_back(inst.x);
                    break;
                case Op::kMatch:
                    hit = true;
                    break;
                case Op::kByte:
                case Op::kClass:
                    dfa.waiting.push_back(pc);
                    break;
                case Op::kFail:
                    break;
                }
                // kOrdered: every pc not yet listed is below the match and cannot win.
                if (hit && dfa.kind == Dfa::Kind::kOrdered) break;
            }
            if (entry == restart_pc_ && !(hit && dfa.kind == Dfa::Kind::kOrdered))
                dfa.waiting.push_back(restart_pc_);
        }
    }
    Dfa::Closure& closure = dfa.closures[size_t(state) * 4 + near]; // waiting may have moved; closures did not
    closure = {static_cast<uint32_t>(waiting_begin), static_cast<uint32_t>(dfa.waiting.size() - waiting_begin), hit};
    return closure;
}

uint32_t Matcher::dfa_build(Dfa& dfa, int32_t state, uint8_t byte) {
    const uint8_t cls = class_[byte];
    const Dfa::Closure closure = dfa_closure(dfa, state, cls);
    const Inst* insts = program_.insts.data();
    dfa_kernel_.clear();
    for (uint32_t i = 0; i < closure.waiting_count; ++i) {
        const uint32_t pc = dfa.waiting[closure.waiting_begin + i];
        if (pc == restart_pc_) {
            dfa_kernel_.push_back(restart_pc_);
            continue;
        }
        const Inst& inst = insts[pc];
        if (!consumes(program_, inst, byte)) continue;
        dfa_kernel_.push_back(dfa.kind == Dfa::Kind::kReverse ? pc : inst.x);
    }
    // kAny: a match may begin at the next byte too.
    if (dfa.kind == Dfa::Kind::kAny && !program_.anchored_start) dfa_kernel_.push_back(0);
    int32_t to = dfa_state(dfa, dfa_kernel_, cls);
    // Full: start the table over with the target, as RE2 resets its cache. `state`
    // is gone with it, so this transition is not recorded.
    const bool flushed = to < 0;
    if (flushed) {
        dfa_flush(dfa);
        to = dfa_state(dfa, dfa_kernel_, cls);
    }
    uint32_t value = static_cast<uint32_t>(to);
    if (closure.hit) value |= kHit;
    if (dfa_kernel_.empty()) value |= kDead;
    // Forward, only a fresh start left, and none can be empty: the next match
    // begins where next_start says.
    if (dfa.kind != Dfa::Kind::kReverse && can_skip_ && !program_.anchored_start &&
        dfa_kernel_.size() == 1 && dfa_kernel_[0] == (dfa.kind == Dfa::Kind::kAny ? 0u : restart_pc_))
        value |= kIdle;
    if (!flushed) dfa.next[dfa.compact ? (size_t(state) << byte_shift_) + byte_class_[byte] : size_t(state) * 256 + byte] = value;
    return value;
}

bool Matcher::compact_may_match(const uint8_t* subject, size_t length, size_t start) {
    make_compact(any_);
    return may_match<true>(subject, length, start);
}

bool Matcher::dfa_may_match(const uint8_t* subject, size_t length, size_t start) {
    return any_.outgrown ? compact_may_match(subject, length, start) : may_match<false>(subject, length, start);
}

template <bool Compact>
bool Matcher::may_match(const uint8_t* subject, size_t length, size_t start) {
    size_t pos = start;
    if (can_skip_ && !program_.anchored_start) {
        pos = next_start(subject, length, pos);
        if (pos >= length) return false; // no empty match: none at the end
    }
    int32_t state = dfa_start(any_, class_before(subject, pos));
    const uint32_t* next = any_.next.data();
    const uint32_t shift = byte_shift_;
    for (; pos < length; ++pos) {
        uint32_t to = next[Compact ? (size_t(state) << shift) + byte_class_[subject[pos]] : size_t(state) * 256 + subject[pos]];
        if (to & kFlags) {
            if (to == kUnbuilt) {
                to = dfa_build(any_, state, subject[pos]);
                next = any_.next.data(); // dfa_build may have grown the table
            }
            if (to & kHit) return true;
            if (to & kDead) return false;
            state = static_cast<int32_t>(to & ~kFlags);
            if (to & kIdle) {
                const size_t ahead = next_start(subject, length, pos + 1);
                if (ahead >= length) return false;
                // The idle state carries the class of subject[pos]; a different byte
                // behind `ahead` needs the idle state of its own class.
                if (class_[subject[ahead - 1]] != class_[subject[pos]]) {
                    state = dfa_start(any_, class_[subject[ahead - 1]]);
                    next = any_.next.data(); // dfa_start may have grown the table
                }
                pos = ahead - 1;
            }
            continue;
        }
        state = static_cast<int32_t>(to);
    }
    return dfa_closure(any_, state, kClassEdge).hit;
}

size_t Matcher::compact_match_end(const uint8_t* subject, size_t length, size_t start, size_t& floor) {
    make_compact(ordered_);
    return match_end<true>(subject, length, start, floor);
}

size_t Matcher::dfa_match_end(const uint8_t* subject, size_t length, size_t start, size_t& floor) {
    return ordered_.outgrown ? compact_match_end(subject, length, start, floor) : match_end<false>(subject, length, start, floor);
}

template <bool Compact>
size_t Matcher::match_end(const uint8_t* subject, size_t length, size_t start, size_t& floor) {
    size_t pos = start;
    if (can_skip_) {
        pos = next_start(subject, length, pos);
        if (pos >= length) return kNoPosition;
    }
    floor = pos;
    int32_t state = dfa_start(ordered_, class_before(subject, pos));
    size_t last = kNoPosition;
    const uint32_t* next = ordered_.next.data();
    const uint32_t shift = byte_shift_;
    for (; pos < length; ++pos) {
        uint32_t to = next[Compact ? (size_t(state) << shift) + byte_class_[subject[pos]] : size_t(state) * 256 + subject[pos]];
        if (to & kFlags) {
            if (to == kUnbuilt) {
                to = dfa_build(ordered_, state, subject[pos]);
                next = ordered_.next.data();
            }
            if (to & kHit) last = pos;
            if (to & kDead) return last;
            state = static_cast<int32_t>(to & ~kFlags);
            if (to & kIdle) { // only a fresh start is left, so no match has been found
                const size_t ahead = next_start(subject, length, pos + 1);
                if (ahead >= length) return kNoPosition;
                floor = ahead;
                // The idle state carries the class of subject[pos]; a different byte
                // behind `ahead` needs the idle state of its own class.
                if (class_[subject[ahead - 1]] != class_[subject[pos]]) {
                    state = dfa_start(ordered_, class_[subject[ahead - 1]]);
                    next = ordered_.next.data(); // dfa_start may have grown the table
                }
                pos = ahead - 1;
            }
            continue;
        }
        state = static_cast<int32_t>(to);
    }
    if (dfa_closure(ordered_, state, kClassEdge).hit) last = length;
    return last;
}

size_t Matcher::compact_match_begin(const uint8_t* subject, size_t length, size_t start, size_t end) {
    make_compact(reverse_);
    return match_begin<true>(subject, length, start, end);
}

size_t Matcher::dfa_match_begin(const uint8_t* subject, size_t length, size_t start, size_t end) {
    return reverse_.outgrown ? compact_match_begin(subject, length, start, end) : match_begin<false>(subject, length, start, end);
}

template <bool Compact>
size_t Matcher::match_begin(const uint8_t* subject, size_t length, size_t start, size_t end) {
    int32_t state = dfa_start(reverse_, class_at(subject, length, end));
    size_t best = kNoPosition;
    const uint32_t* next = reverse_.next.data();
    const uint32_t shift = byte_shift_;
    for (size_t pos = end; pos > start; --pos) {
        uint32_t to = next[Compact ? (size_t(state) << shift) + byte_class_[subject[pos - 1]]
                                   : size_t(state) * 256 + subject[pos - 1]];
        if (to & kFlags) {
            if (to == kUnbuilt) {
                to = dfa_build(reverse_, state, subject[pos - 1]);
                next = reverse_.next.data();
            }
            if (to & kHit) best = pos;
            if (to & kDead) return best;
            state = static_cast<int32_t>(to & ~kFlags);
            continue;
        }
        state = static_cast<int32_t>(to);
    }
    // At `start` the byte behind is still the subject's: assertions see it.
    if (dfa_closure(reverse_, state, class_before(subject, start)).hit) best = start;
    return best;
}

// Optional literals are the only choice points: each one taken leaves a resume
// point (skip it instead), tried in turn when what follows fails.
bool Matcher::find_steps(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                         uint32_t slot_count) const {
    if (start != 0) return false;
    const Step* steps = program_.steps.data();
    const uint32_t n = static_cast<uint32_t>(program_.steps.size());
    const char* literals = program_.literals.data();
    uint32_t resume_step[kMaxSteps];
    size_t resume_pos[kMaxSteps];
    uint32_t depth = 0;
    uint32_t i = 0;
    size_t p = 0;
    const auto literal_at = [&](uint32_t s) {
        const Step& step = steps[s];
        if (step_mask_[s] != 0 && length - p >= 8) {
            uint64_t word;
            std::memcpy(&word, subject + p, 8);
            return (word & step_mask_[s]) == step_word_[s];
        }
        return length - p >= step.length &&
               std::memcmp(subject + p, literals + step.offset, step.length) == 0;
    };
    for (;;) {
        for (; i < n; ++i) {
            const Step& step = steps[i];
            switch (static_cast<StepKind>(step.kind)) {
            case StepKind::kLiteral:
                if (!literal_at(i)) goto failed;
                p += step.length;
                break;
            case StepKind::kOptional:
                if (literal_at(i)) {
                    resume_step[depth] = i + 1;
                    resume_pos[depth++] = p;
                    p += step.length;
                }
                break;
            case StepKind::kCaptureUntil: {
                const void* stop = std::memchr(subject + p, step.byte, length - p);
                const size_t end = stop == nullptr
                                       ? length
                                       : static_cast<size_t>(static_cast<const uint8_t*>(stop) - subject);
                if (end == p || stop == nullptr) goto failed; // the next step needs the stop byte
                if (2 * step.group + 1 < slot_count) {
                    caps[2 * step.group] = p;
                    caps[2 * step.group + 1] = end;
                }
                p = end;
                break;
            }
            case StepKind::kRest:
                if (p == length && (step.flags & kRestMayBeEmpty) == 0) goto failed;
                if ((step.flags & kRestNoNewline) != 0 &&
                    std::memchr(subject + p, '\n', length - p) != nullptr)
                    goto failed;
                p = length;
                break;
            }
        }
        if (p == length) {
            if (slot_count != 0) {
                caps[0] = 0;
                caps[1] = length;
            }
            return true;
        }
    failed:
        if (depth == 0) return false;
        --depth;
        i = resume_step[depth];
        p = resume_pos[depth];
    }
}

bool Matcher::find_fast(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                        uint32_t slot_count) {
    if (leads_) return find_leading(subject, length, start, caps, slot_count);
    if (match_only(program_.tier))
        throw std::logic_error("tyran: this program was compiled for matching only");
    if (program_.tier == Tier::kGeneral)
        return program_.from_end         ? find_at_end(subject, length, start, caps, slot_count)
               : program_.anchored_start ? find_at_start(subject, length, start, caps, slot_count)
                                         : find_general<true>(subject, length, start, caps, slot_count);
    if (program_.tier == Tier::kSteps) return find_steps(subject, length, start, caps, slot_count);
    size_t begin;
    size_t end;
    if (program_.tier == Tier::kLiteral) {
        begin = find_text(subject, length, start, program_.literals.data(), program_.tier_arg, false);
        if (begin == length) return false;
        end = begin + program_.tier_arg;
    } else {
        if (start >= length) return false;
        begin = members_.find<true>(subject, length, start);
        if (begin == length) return false;
        end = begin + 1;
        if (program_.tier_arg == 1) end = members_.find<false>(subject, length, end);
    }
    if (slot_count != 0) { // these tiers have no groups: slots are the whole match
        caps[0] = begin;
        caps[1] = end;
        for (uint32_t i = 2; i < slot_count; ++i) caps[i] = kNoPosition;
    }
    return true;
}

void Matcher::clear(ThreadList& list) {
    list.size = 0;
    if (++list.generation == 0) {
        std::fill(list.marks.begin(), list.marks.end(), 0u);
        list.generation = 1;
    }
}

// Follows everything reachable from `pc` without consuming a byte, in priority
// order, and lists the instructions that are waiting on one. `caps` is edited
// in place and restored before returning.
void Matcher::add(ThreadList& list, uint32_t pc, const uint8_t* subject, size_t length,
                  size_t pos, size_t* caps) {
    const Inst* insts = program_.insts.data();
    stack_.clear();
    stack_.push_back({pc, kNoSlot, 0});
    while (!stack_.empty()) {
        const Pending pending = stack_.back();
        stack_.pop_back();
        if (pending.slot != kNoSlot) {
            caps[pending.slot] = pending.saved;
            continue;
        }
        pc = pending.pc;
        for (;;) {
            if (list.marks[pc] == list.generation) break;
            list.marks[pc] = list.generation;
            const Inst& inst = insts[pc];
            switch (static_cast<Op>(inst.op)) {
            case Op::kJump:
                pc = inst.x;
                continue;
            case Op::kSplit:
                stack_.push_back({inst.y, kNoSlot, 0});
                pc = inst.x;
                continue;
            case Op::kSave:
                if (inst.y < slot_count_) {
                    stack_.push_back({0, inst.y, caps[inst.y]});
                    caps[inst.y] = pos;
                }
                pc = inst.x;
                continue;
            case Op::kAssert:
                if (!holds(inst.arg, subject, length, pos)) break;
                pc = inst.x;
                continue;
            case Op::kFail:
                break;
            default: // kByte, kClass, kMatch: waits for the step loop
                list.pcs[list.size] = pc;
                if (slot_count_ != 0)
                    std::memcpy(list.caps.data() + size_t{list.size} * slot_count_, caps,
                                slot_count_ * sizeof(size_t));
                ++list.size;
                break;
            }
            break;
        }
    }
}

bool Matcher::find(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                   uint32_t slot_count) {
    if (find_fast_) return find_fast(subject, length, start, caps, slot_count);
    return find_general<false>(subject, length, start, caps, slot_count);
}

// One walk from each place the text occurs gives the match and its groups.
bool Matcher::find_leading(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                           uint32_t slot_count) {
    size_t begin = next_start(subject, length, start);
    if (begin >= length) return false;
    if (onepass_ == OnePass::kUnbuilt) onepass_ = build_onepass() ? OnePass::kYes : OnePass::kNo;
    if (onepass_ == OnePass::kNo) {
        leads_ = false;
        find_fast_ = ordered_.outgrown || reverse_.outgrown;
        return find_general<true>(subject, length, start, caps, slot_count);
    }
    size_t failed = 0; // bytes read by walks that found nothing
    while (failed <= kMaxFailedWalk) {
        size_t reached;
        if (find_onepass_first(subject, length, begin, caps, slot_count, reached)) return true;
        failed += reached - begin;
        begin = next_start(subject, length, begin + 1);
        if (begin >= length) return false;
    }
    return find_general<true>(subject, length, begin, caps, slot_count);
}

template <bool MayBeOutgrown>
bool Matcher::find_general(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                           uint32_t slot_count) {
    if (prefilter_rejects(subject, length, start)) return false;
    size_t floor = start;
    const size_t end = MayBeOutgrown ? dfa_match_end(subject, length, start, floor)
                                     : match_end<false>(subject, length, start, floor);
    if (end == kNoPosition) return false;
    if (slot_count > 2) return find_groups(subject, length, floor, end, caps, slot_count);
    const size_t begin = MayBeOutgrown ? dfa_match_begin(subject, length, floor, end)
                                       : match_begin<false>(subject, length, floor, end);
    // A compiled program always agrees on the bounds; a decoded blob's paths are
    // not checked (see check_span), and its DFAs and step 3 could disagree.
    if (begin == kNoPosition || begin > end)
        throw std::runtime_error("tyran: malformed program: no match begins before the DFA's end");
    if (slot_count == 2) {
        caps[0] = begin;
        caps[1] = end;
    }
    return true;
}

// The match begins at 0 or nowhere.
bool Matcher::find_at_start(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                            uint32_t slot_count) {
    if (start != 0) return false;
    if (onepass_ == OnePass::kUnbuilt) onepass_ = build_onepass() ? OnePass::kYes : OnePass::kNo;
    if (can_skip_ && (length == 0 || !first_.in[subject[0]])) return false;
    // The prefilter reads the whole subject; most one-pass walks fail in a few bytes.
    if ((onepass_ != OnePass::kYes || onepass_runs_on_) && prefilter_rejects(subject, length, 0))
        return false;
    size_t reached;
    if (onepass_ == OnePass::kYes) return find_onepass_first(subject, length, 0, caps, slot_count, reached);
    size_t floor = 0;
    const size_t end = dfa_match_end(subject, length, 0, floor);
    if (end == kNoPosition) return false;
    if (slot_count > 2) {
        if (!find_anchored(subject, length, 0, end, caps, slot_count) || caps[1] != end)
            throw std::runtime_error("tyran: malformed program: step 3 and the DFAs disagree on the match");
    } else if (slot_count == 2) {
        caps[0] = 0;
        caps[1] = end;
    }
    return true;
}

// The match's end is the subject's: only its beginning is left to find.
bool Matcher::find_at_end(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                          uint32_t slot_count) {
    size_t floor = start;
    if (program_.long_tail) { // most of the subject may be read: rule out what can be first
        if (prefilter_rejects(subject, length, start)) return false;
        if (can_skip_) {
            floor = next_start(subject, length, start);
            if (floor >= length) return false;
        }
    }
    const size_t begin = dfa_match_begin(subject, length, floor, length);
    if (begin == kNoPosition) return false;
    if (slot_count > 2) {
        if (onepass_ == OnePass::kUnbuilt) onepass_ = build_onepass() ? OnePass::kYes : OnePass::kNo;
        if (!find_anchored(subject, length, begin, length, caps, slot_count) || caps[0] != begin ||
            caps[1] != length)
            throw std::runtime_error("tyran: malformed program: step 3 and the DFAs disagree on the match");
    } else if (slot_count == 2) {
        caps[0] = begin;
        caps[1] = length;
    }
    return true;
}

bool Matcher::find_groups(const uint8_t* subject, size_t length, size_t floor, size_t end, size_t* caps,
                          uint32_t slot_count) {
    if (onepass_ == OnePass::kUnbuilt) onepass_ = build_onepass() ? OnePass::kYes : OnePass::kNo;
    // A match from `floor` to `end` makes floor the leftmost beginning (none
    // begins before it): the reverse scan is not needed.
    size_t begin = floor;
    if (onepass_ != OnePass::kYes || !find_onepass(subject, length, floor, end, caps, slot_count)) {
        begin = dfa_match_begin(subject, length, floor, end);
        if (begin == kNoPosition || begin > end)
            throw std::runtime_error("tyran: malformed program: no match begins before the DFA's end");
        if (!find_anchored(subject, length, begin, end, caps, slot_count))
            throw std::runtime_error("tyran: malformed program: step 3 and the DFAs disagree on the match");
    }
    if (caps[0] != begin || caps[1] != end)
        throw std::runtime_error("tyran: malformed program: step 3 and the DFAs disagree on the match");
    return true;
}

bool Matcher::find_bounded(const uint8_t* subject, size_t length, size_t limit, size_t start,
                           size_t* caps, uint32_t slot_count) {
    if (program_.insts.size() * (limit - start + 1) <= kBitStateBits)
        return find_backtrack(subject, length, limit, start, caps, slot_count, false);
    return find_nfa(subject, length, limit, start, caps, slot_count, false);
}

bool Matcher::find_anchored(const uint8_t* subject, size_t length, size_t begin, size_t limit,
                            size_t* caps, uint32_t slot_count) {
    if (onepass_ == OnePass::kYes) return find_onepass(subject, length, begin, limit, caps, slot_count);
    if (program_.insts.size() * (limit - begin + 1) <= kBitStateBits)
        return find_backtrack(subject, length, limit, begin, caps, slot_count, true);
    return find_nfa(subject, length, limit, begin, caps, slot_count, true);
}

// One-pass: from every node, each byte class is taken by at most one instruction
// in the node's closure, and every instruction there is reached by one path. The
// match's bounds are known, so the walk need not weigh a match against going on:
// it takes the one path that consumes subject[begin, limit) and the match at the
// end. Any shape outside that (two ways to take a byte, two paths to one pc, two
// matches) is not one-pass.
bool Matcher::build_onepass() {
    const Inst* insts = program_.insts.data();
    const uint32_t count = static_cast<uint32_t>(program_.insts.size());

    const uint32_t classes = byte_classes_;
    const uint32_t stride = classes + 2; // of a finished row
    uint8_t representative[256];
    for (int b = 255; b >= 0; --b) representative[byte_class_[b]] = static_cast<uint8_t>(b);

    struct Pending {
        uint32_t pc;
        uint32_t saves; // the path's saves to keep
        uint32_t asserts;
    };
    std::vector<int32_t> node_of(count, -1);
    std::vector<uint32_t> roots{0};
    std::vector<uint32_t> seen(count, 0); // seen[pc] == node + 1: reached from that node
    std::vector<uint32_t> path;
    std::vector<Pending> stack;
    node_of[0] = 0;
    const auto fail = [&]() {
        onepass_table_.clear();
        onepass_match_.clear();
        onepass_actions_.clear();
        onepass_saves_.clear();
        return false;
    };
    const auto action = [&](uint32_t next, uint32_t asserts) {
        onepass_actions_.push_back({next, static_cast<uint32_t>(onepass_saves_.size()),
                                    static_cast<uint32_t>(path.size()), asserts, false, false});
        onepass_saves_.insert(onepass_saves_.end(), path.begin(), path.end());
        return static_cast<int32_t>(onepass_actions_.size() - 1);
    };
    for (uint32_t node = 0; node < roots.size(); ++node) {
        onepass_table_.resize(size_t(roots.size()) * classes, -1);
        onepass_match_.resize(roots.size(), -1);
        path.clear();
        stack.assign(1, {roots[node], 0, 0});
        while (!stack.empty()) {
            const Pending pending = stack.back();
            stack.pop_back();
            path.resize(pending.saves);
            uint32_t pc = pending.pc;
            uint32_t asserts = pending.asserts;
            for (;;) {
                if (seen[pc] == node + 1) return fail(); // two paths to one pc
                seen[pc] = node + 1;
                const Inst& inst = insts[pc];
                bool more = true;
                switch (static_cast<Op>(inst.op)) {
                case Op::kSplit:
                    stack.push_back({inst.y, static_cast<uint32_t>(path.size()), asserts});
                    pc = inst.x;
                    break;
                case Op::kJump:
                    pc = inst.x;
                    break;
                case Op::kSave:
                    path.push_back(inst.y);
                    pc = inst.x;
                    break;
                case Op::kAssert:
                    asserts |= 1u << inst.arg;
                    pc = inst.x;
                    break;
                case Op::kMatch:
                    if (onepass_match_[node] >= 0) return fail(); // two matches
                    onepass_match_[node] = action(0, asserts);
                    more = false;
                    break;
                case Op::kByte:
                case Op::kClass: {
                    if (node_of[inst.x] < 0) {
                        if (roots.size() >= kMaxOnePassNodes) return fail();
                        node_of[inst.x] = static_cast<int32_t>(roots.size());
                        roots.push_back(inst.x);
                        onepass_table_.resize(size_t(roots.size()) * classes, -1);
                        onepass_match_.resize(roots.size(), -1);
                    }
                    const int32_t taken = action(static_cast<uint32_t>(node_of[inst.x]), asserts);
                    // Paths are walked in priority order: a match listed already wins.
                    onepass_actions_[taken].below_match = onepass_match_[node] >= 0;
                    for (uint32_t c = 0; c < classes; ++c) {
                        if (!consumes(program_, inst, representative[c])) continue;
                        int32_t& cell = onepass_table_[size_t(node) * classes + c];
                        if (cell >= 0) return fail(); // two ways to take one byte
                        cell = taken;
                    }
                    more = false;
                    break;
                }
                case Op::kFail:
                    more = false;
                    break;
                }
                if (!more) break;
            }
        }
    }
    onepass_runs_on_ = false;
    for (size_t node = 0; node < roots.size(); ++node) {
        if (onepass_match_[node] >= 0) continue;
        int stay = 0;
        for (int b = 0; b < 256; ++b) {
            const int32_t taken = onepass_table_[node * classes + byte_class_[b]];
            stay += taken >= 0 && onepass_actions_[taken].next == node;
        }
        onepass_runs_on_ |= stay >= 128;
    }
    // A match is passed over when the byte leads, for certain, to a preferred one;
    // a byte that then has nothing else to do is a plain move: the cell holds its node.
    for (size_t i = 0; i < onepass_table_.size(); ++i) {
        const int32_t taken = onepass_table_[i];
        if (taken < 0) continue;
        OnePassAction& act = onepass_actions_[taken];
        const int32_t here = onepass_match_[i / classes];
        const int32_t there = onepass_match_[act.next];
        act.outranks_match = here < 0 || (!act.below_match && act.asserts == 0 && there >= 0 &&
                                          onepass_actions_[there].asserts == 0);
        if (act.outranks_match && act.asserts == 0 && act.save_count == 0)
            onepass_table_[i] = static_cast<int32_t>(kPlainMove | (act.next * stride));
    }
    // The walks know a node by its row's offset: its cells, its match action, the bytes that leave it.
    std::vector<int32_t> rows;
    rows.reserve(roots.size() * stride);
    for (size_t node = 0; node < roots.size(); ++node) {
        const auto row = onepass_table_.begin() + static_cast<ptrdiff_t>(node * classes);
        rows.insert(rows.end(), row, row + classes);
        rows.push_back(onepass_match_[node]);
        rows.push_back(0);
    }
    onepass_table_ = std::move(rows);
    for (OnePassAction& act : onepass_actions_) act.next *= stride;
    for (size_t node = 0; node < roots.size(); ++node) {
        int32_t* row = onepass_table_.data() + node * stride;
        const int32_t stay = static_cast<int32_t>(kPlainMove | (node * stride));
        uint8_t leaves[4] = {}; // how many bytes leave the node, then which
        int count = 0;
        for (int b = 0; b < 256; ++b)
            if (row[byte_class_[b]] != stay && ++count <= 3) leaves[count] = static_cast<uint8_t>(b);
        if (count > 3) continue;
        leaves[0] = static_cast<uint8_t>(count);
        std::memcpy(&row[classes + 1], leaves, sizeof(leaves));
        for (uint32_t c = 0; c < classes; ++c)
            if (row[c] == stay) row[c] |= static_cast<int32_t>(kRunsOn);
    }
    return true;
}

bool Matcher::onepass_holds(const OnePassAction& act, const uint8_t* subject, size_t length,
                            size_t pos) const {
    for (uint32_t k = static_cast<uint32_t>(Assert::kBeginText); act.asserts >> k; ++k)
        if (((act.asserts >> k) & 1u) && !holds(static_cast<uint8_t>(k), subject, length, pos))
            return false;
    return true;
}

void Matcher::onepass_save(const OnePassAction& act, size_t pos, size_t* caps,
                           uint32_t slot_count) const {
    for (uint32_t i = 0; i < act.save_count; ++i) {
        const uint32_t slot = onepass_saves_[act.save_begin + i];
        if (slot < slot_count) caps[slot] = pos;
    }
}

// The leftmost-first match beginning at `begin`, its end not known: there is one path, so
// it is the last match on it, or the first that outranks going on.
bool Matcher::find_onepass_first(const uint8_t* subject, size_t length, size_t begin, size_t* caps,
                                 uint32_t slot_count, size_t& reached) {
    const int32_t* table = onepass_table_.data();
    const uint32_t classes = byte_classes_;
    trial_.assign(slot_count, kNoPosition);
    bool found = false;
    uint32_t node = 0;
    for (size_t pos = begin;; ++pos) {
        const int32_t taken =
            pos < length ? table[node + byte_class_[subject[pos]]] : -1;
        if (taken >= static_cast<int32_t>(kPlainMove)) {
            node = static_cast<uint32_t>(taken) & ~(kPlainMove | kRunsOn);
            if (taken & kRunsOn) pos = leave_node(table + node + classes + 1, subject, length, pos + 1) - 1;
            continue;
        }
        const OnePassAction* act = taken < 0 ? nullptr : &onepass_actions_[taken];
        const int32_t match = table[node + classes];
        if (match >= 0 && (act == nullptr || !act->outranks_match) &&
            onepass_holds(onepass_actions_[match], subject, length, pos)) {
            std::copy(trial_.begin(), trial_.end(), caps);
            onepass_save(onepass_actions_[match], pos, caps, slot_count);
            found = true;
            if (act != nullptr && act->below_match) return true;
        }
        if (act == nullptr || !onepass_holds(*act, subject, length, pos)) {
            reached = pos;
            return found;
        }
        onepass_save(*act, pos, trial_.data(), slot_count);
        node = act->next;
    }
}

bool Matcher::find_onepass(const uint8_t* subject, size_t length, size_t begin, size_t limit,
                           size_t* caps, uint32_t slot_count) const {
    const int32_t* table = onepass_table_.data();
    const OnePassAction* actions = onepass_actions_.data();
    const uint32_t classes = byte_classes_;
    for (uint32_t i = 0; i < slot_count; ++i) caps[i] = kNoPosition;
    uint32_t node = 0;
    for (size_t pos = begin;; ++pos) {
        const int32_t taken = table[node + (pos < limit ? byte_class_[subject[pos]] : classes)];
        if (taken < 0) return false;
        if (taken >= static_cast<int32_t>(kPlainMove)) {
            node = static_cast<uint32_t>(taken) & ~(kPlainMove | kRunsOn);
            continue;
        }
        const OnePassAction& act = actions[taken];
        if (!onepass_holds(act, subject, length, pos)) return false;
        onepass_save(act, pos, caps, slot_count);
        if (pos == limit) return true;
        node = act.next;
    }
}

bool Matcher::find_backtrack(const uint8_t* subject, size_t length, size_t limit, size_t start,
                             size_t* caps, uint32_t slot_count, bool anchored) {
    const size_t width = limit - start + 1;
    visited_.assign((program_.insts.size() * width + 63) / 64, 0);
    trial_.assign(slot_count, kNoPosition);
    if (anchored) return backtrack_from(subject, length, limit, start, start, width, caps, slot_count);
    if (program_.anchored_start)
        return start == 0 && backtrack_from(subject, length, limit, 0, start, width, caps, slot_count);
    for (size_t begin = start; begin <= limit; ++begin) {
        if (can_skip_) {
            begin = next_start(subject, limit, begin);
            if (begin >= limit) return false; // no empty match: none can begin at the end
        }
        if (backtrack_from(subject, length, limit, begin, start, width, caps, slot_count))
            return true;
    }
    return false;
}

// Depth-first from (pc 0, begin), higher-priority branch first: the first kMatch
// reached is the leftmost-first match beginning at `begin`. An (instruction,
// position) pair tried before, from this or an earlier beginning, led to no
// match then and cannot now, so it is never tried twice.
bool Matcher::backtrack_from(const uint8_t* subject, size_t length, size_t limit, size_t begin,
                             size_t start, size_t width, size_t* caps, uint32_t slot_count) {
    const Inst* insts = program_.insts.data();
    const ByteSet* classes = program_.classes.data();
    jobs_.clear();
    jobs_.push_back({0, kNoSlot, begin});
    while (!jobs_.empty()) {
        const Pending job = jobs_.back();
        jobs_.pop_back();
        if (job.pc == kNoSlot) { // undo a capture on the way back out
            trial_[job.slot] = job.saved;
            continue;
        }
        uint32_t pc = job.pc;
        size_t pos = job.saved;
        for (;;) {
            const size_t bit = size_t{pc} * width + (pos - start);
            if ((visited_[bit >> 6] >> (bit & 63)) & 1u) break;
            visited_[bit >> 6] |= uint64_t{1} << (bit & 63);
            const Inst& inst = insts[pc];
            switch (static_cast<Op>(inst.op)) {
            case Op::kByte:
                if (pos < limit && subject[pos] == inst.arg) {
                    pc = inst.x;
                    ++pos;
                    continue;
                }
                break;
            case Op::kClass:
                if (pos < limit && classes[inst.y].has(subject[pos])) {
                    pc = inst.x;
                    ++pos;
                    continue;
                }
                break;
            case Op::kSplit:
                jobs_.push_back({inst.y, kNoSlot, pos});
                pc = inst.x;
                continue;
            case Op::kJump:
                pc = inst.x;
                continue;
            case Op::kSave:
                if (inst.y < slot_count) {
                    jobs_.push_back({kNoSlot, inst.y, trial_[inst.y]});
                    trial_[inst.y] = pos;
                }
                pc = inst.x;
                continue;
            case Op::kAssert:
                if (!holds(inst.arg, subject, length, pos)) break;
                pc = inst.x;
                continue;
            case Op::kMatch:
                if (slot_count != 0)
                    std::memcpy(caps, trial_.data(), slot_count * sizeof(size_t));
                return true;
            case Op::kFail:
                break;
            }
            break;
        }
    }
    return false;
}

bool Matcher::find_nfa(const uint8_t* subject, size_t length, size_t limit, size_t start,
                       size_t* caps, uint32_t slot_count, bool anchored) {
    // Threads may begin at `start` only (anchored), at offset 0 only (an
    // anchored program), or anywhere.
    const bool one_start = anchored || program_.anchored_start;
    const size_t only_at = anchored ? start : 0;
    slot_count_ = slot_count;
    const size_t cap_cells = program_.insts.size() * slot_count;
    for (ThreadList& list : lists_) {
        if (list.caps.size() < cap_cells) list.caps.resize(cap_cells);
        clear(list);
    }
    seed_.assign(slot_count, kNoPosition);

    const Inst* insts = program_.insts.data();
    const ByteSet* classes = program_.classes.data();
    ThreadList* current = &lists_[0];
    ThreadList* next = &lists_[1];
    bool found = false;

    for (size_t pos = start;; ++pos) {
        // No thread alive: jump to the next byte a match can begin with.
        if (!found && current->size == 0 && can_skip_ && !one_start) {
            const size_t skipped_to = next_start(subject, limit, pos);
            if (skipped_to >= limit) break;
            // The list's marks belong to `pos`: an instruction tried there (an
            // assertion that failed) may hold at the new position.
            if (skipped_to != pos) clear(*current);
            pos = skipped_to;
        }
        // A match may begin here, at lower priority than every thread already
        // running — but not once a match has been found (leftmost wins).
        if (!found && (!one_start || pos == only_at))
            add(*current, 0, subject, length, pos, seed_.data());
        if (current->size == 0 && (found || (one_start && pos >= only_at))) break;

        clear(*next);
        for (uint32_t i = 0; i < current->size; ++i) {
            const Inst& inst = insts[current->pcs[i]];
            size_t* thread_caps = current->caps.data() + size_t{i} * slot_count;
            if (static_cast<Op>(inst.op) == Op::kMatch) {
                if (slot_count == 0) return true;
                std::memcpy(caps, thread_caps, slot_count * sizeof(size_t));
                found = true;
                break; // threads after this one are lower priority: cut them
            }
            if (pos >= limit) continue;
            const uint8_t c = subject[pos];
            const bool takes = static_cast<Op>(inst.op) == Op::kByte ? c == inst.arg
                                                                     : classes[inst.y].has(c);
            if (takes) add(*next, inst.x, subject, length, pos + 1, thread_caps);
        }
        ThreadList* swap = current;
        current = next;
        next = swap;
        if (pos >= limit) break;
    }
    return found;
}

bool Matcher::is_match(const uint8_t* subject, size_t length) {
    if (program_.tier == Tier::kTable)
        return table::match(&table_, subject, static_cast<uint32_t>(length)) != 0;
    if (program_.tier == Tier::kLiteralProgram)
        return literal_program::match(&literal_program_, subject, static_cast<uint32_t>(length)) != 0;
    if (program_.tier != Tier::kGeneral) return find_fast(subject, length, 0, nullptr, 0);
    if (prefilter_rejects(subject, length, 0)) return false;
    return dfa_may_match(subject, length, 0);
}

// RE2::GlobalReplace's loop: an empty match directly after the previous match
// is not a match — one byte is copied through and the search moves on.
size_t Matcher::sweep(const uint8_t* subject, size_t length, std::string* out,
                      std::vector<size_t>* spans) {
    const uint32_t slots = spans != nullptr ? 2 * (program_.group_count + 1)
                           : out != nullptr ? template_slots_
                                            : 2;
    matched_.resize(slots);
    size_t pos = 0;
    size_t count = 0;
    size_t last_end = kNoPosition;
    while (pos <= length) {
        if (!find(subject, length, pos, matched_.data(), slots)) break;
        const size_t begin = matched_[0];
        const size_t end = matched_[1];
        check_span(pos, begin, end, length);
        if (begin == last_end && end == begin) {
            if (out != nullptr && pos < length) out->push_back(static_cast<char>(subject[pos]));
            ++pos;
            continue;
        }
        if (out != nullptr) {
            out->append(reinterpret_cast<const char*>(subject) + pos, begin - pos);
            for (const Segment& segment : program_.segments) {
                if (segment.group == kLiteralSegment) {
                    out->append(program_.literals, segment.offset, segment.length);
                } else if (matched_[2 * segment.group] != kNoPosition) {
                    const size_t from = matched_[2 * segment.group];
                    check_span(0, from, matched_[2 * segment.group + 1], length);
                    out->append(reinterpret_cast<const char*>(subject) + from,
                                matched_[2 * segment.group + 1] - from);
                }
            }
        }
        if (spans != nullptr) {
            check_groups(matched_.data(), slots, length);
            spans->insert(spans->end(), matched_.begin(), matched_.begin() + slots);
        }
        pos = end;
        last_end = end;
        ++count;
    }
    if (out != nullptr && count != 0 && pos < length)
        out->append(reinterpret_cast<const char*>(subject) + pos, length - pos);
    return count;
}

size_t Matcher::count(const uint8_t* subject, size_t length) {
    if (program_.tier == Tier::kClassRun) return members_.count(subject, length, program_.tier_arg == 1);
    return sweep(subject, length, nullptr, nullptr);
}

bool Matcher::replace_all(const uint8_t* subject, size_t length, std::string& out) {
    return sweep(subject, length, &out, nullptr) != 0;
}

size_t Matcher::find_all(const uint8_t* subject, size_t length, std::vector<size_t>& spans) {
    return sweep(subject, length, nullptr, &spans);
}

void Matcher::check_groups(const size_t* caps, uint32_t slots, size_t length) const {
    for (uint32_t slot = 0; slot < slots; slot += 2)
        if (caps[slot] != kNoPosition) check_span(0, caps[slot], caps[slot + 1], length);
}

bool Matcher::search(const uint8_t* subject, size_t length, std::vector<size_t>& caps) {
    const uint32_t slots = 2 * (program_.group_count + 1);
    caps.resize(slots);
    if (!find(subject, length, 0, caps.data(), slots)) return false;
    check_groups(caps.data(), slots, length);
    return true;
}

bool Matcher::extract(const uint8_t* subject, size_t length, uint32_t group, size_t& begin,
                      size_t& size) {
    const uint32_t slots = 2 * (group + 1);
    matched_.resize(slots);
    if (!find(subject, length, 0, matched_.data(), slots)) return false;
    begin = matched_[2 * group];
    if (begin != kNoPosition) check_span(0, begin, matched_[2 * group + 1], length);
    size = begin == kNoPosition ? 0 : matched_[2 * group + 1] - begin;
    return true;
}

} // namespace tyran
