#include "tyran/matcher.h"

#include <algorithm>
#include <cstring>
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
// Bounds each lazy DFA's memory (1 KiB of transitions per state). Past it the
// matcher stops using that DFA for the rest of its life.
// shortcut: no cache flush-and-rebuild as RE2 does; add one if a real pattern
// overflows this.
constexpr size_t kMaxDfaStates = 2048;
// find_backtrack's bitmap, in bits (RE2's BitState uses the same bound): 32 KiB.
constexpr size_t kBitStateBits = 256 * 1024;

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

inline bool consumes(const Program& program, const Inst& inst, uint8_t byte) {
    return static_cast<Op>(inst.op) == Op::kByte ? byte == inst.arg : program.classes[inst.y].has(byte);
}

} // namespace

Matcher::Matcher(const Program& program) : program_(program) {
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
            in_class_[b] = program.classes[0].has(static_cast<uint8_t>(b));
    if (program.tier != Tier::kGeneral) return;

    dfa_marks_.assign(count, 0);
    restart_pc_ = static_cast<uint32_t>(count);
    any_.kind = Dfa::Kind::kAny;
    ordered_.kind = Dfa::Kind::kOrdered;
    reverse_.kind = Dfa::Kind::kReverse;
    any_.usable = true;
    // An anchored pattern is tried at one position only: find needs no DFA to
    // find its bounds (see find).
    ordered_.usable = reverse_.usable = !program.anchored_start;
    bool context = false; // \b, \B or a line anchor: the DFAs need the byte classes
    for (const Inst& inst : program.insts)
        if (static_cast<Op>(inst.op) == Op::kAssert &&
            inst.arg != static_cast<uint8_t>(Assert::kBeginText) &&
            inst.arg != static_cast<uint8_t>(Assert::kEndText))
            context = true;
    if (context)
        for (int b = 0; b < 256; ++b)
            class_[b] = b == '\n' ? kClassNewline : is_word(static_cast<uint8_t>(b)) ? kClassWord : kClassOther;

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
            first_[inst.arg] = 1;
            break;
        case Op::kClass:
            for (int b = 0; b < 256; ++b)
                if (program.classes[inst.y].has(static_cast<uint8_t>(b))) first_[b] = 1;
            break;
        case Op::kFail:
            break;
        }
    }
    int members = 0;
    for (int b = 0; b < 256; ++b)
        if (first_[b]) {
            ++members;
            first_single_ = b;
        }
    if (members != 1) first_single_ = -1;
    can_skip_ = !nullable && members < 256;
}

bool Matcher::prefilter_rejects(const uint8_t* subject, size_t length, size_t start) const {
    if (program_.prefilter_len == 0) return false;
    const std::string_view text(reinterpret_cast<const char*>(subject), length);
    return text.find(std::string_view(program_.literals.data(), program_.prefilter_len), start) ==
           std::string_view::npos;
}

size_t Matcher::next_start(const uint8_t* subject, size_t length, size_t pos) const {
    if (pos >= length) return length;
    if (first_single_ >= 0) {
        const void* hit = std::memchr(subject + pos, first_single_, length - pos);
        return hit == nullptr ? length : static_cast<const uint8_t*>(hit) - subject;
    }
    while (pos < length && !first_[subject[pos]]) ++pos;
    return pos;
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
    dfa.states.push_back({static_cast<uint32_t>(dfa.kernels.size()), static_cast<uint32_t>(kernel.size()), cls});
    dfa.kernels.insert(dfa.kernels.end(), kernel.begin(), kernel.end());
    for (int i = 0; i < 4; ++i) dfa.closures.push_back({kUnknown, 0, false});
    dfa.next.resize(dfa.next.size() + 256, kUnbuilt);
    dfa.index.emplace(dfa_key_, id);
    return id;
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
        dfa_kernel_.assign(1, restart_pc_);
        break;
    case Dfa::Kind::kReverse:
        dfa_kernel_ = match_pcs_;
        break;
    }
    dfa.start[cls] = dfa_state(dfa, dfa_kernel_, cls);
    return dfa.start[cls];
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
    const int32_t to = dfa_state(dfa, dfa_kernel_, cls);
    if (to < 0) return kUnbuilt;
    uint32_t value = static_cast<uint32_t>(to);
    if (closure.hit) value |= kHit;
    if (dfa_kernel_.empty()) value |= kDead;
    // Forward, only a fresh start left, and none can be empty: the next match
    // begins where next_start says.
    if (dfa.kind != Dfa::Kind::kReverse && can_skip_ && !program_.anchored_start &&
        dfa_kernel_.size() == 1 && dfa_kernel_[0] == (dfa.kind == Dfa::Kind::kAny ? 0u : restart_pc_))
        value |= kIdle;
    dfa.next[size_t(state) * 256 + byte] = value;
    return value;
}

bool Matcher::dfa_may_match(const uint8_t* subject, size_t length, size_t start) {
    size_t pos = start;
    if (can_skip_ && !program_.anchored_start) {
        pos = next_start(subject, length, pos);
        if (pos >= length) return false; // no empty match: none at the end
    }
    int32_t state = dfa_start(any_, class_before(subject, pos));
    if (state < 0) {
        any_.usable = false;
        return true;
    }
    const uint32_t* next = any_.next.data();
    for (; pos < length; ++pos) {
        uint32_t to = next[size_t(state) * 256 + subject[pos]];
        if (to & kFlags) {
            if (to == kUnbuilt) {
                to = dfa_build(any_, state, subject[pos]);
                if (to == kUnbuilt) {
                    any_.usable = false;
                    return true;
                }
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
                    if (state < 0) {
                        any_.usable = false;
                        return true;
                    }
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

size_t Matcher::dfa_match_end(const uint8_t* subject, size_t length, size_t start) {
    size_t pos = start;
    if (can_skip_) {
        pos = next_start(subject, length, pos);
        if (pos >= length) return kNoPosition;
    }
    int32_t state = dfa_start(ordered_, class_before(subject, pos));
    if (state < 0) {
        ordered_.usable = false;
        return kNoPosition;
    }
    size_t last = kNoPosition;
    const uint32_t* next = ordered_.next.data();
    for (; pos < length; ++pos) {
        uint32_t to = next[size_t(state) * 256 + subject[pos]];
        if (to & kFlags) {
            if (to == kUnbuilt) {
                to = dfa_build(ordered_, state, subject[pos]);
                if (to == kUnbuilt) {
                    ordered_.usable = false;
                    return kNoPosition;
                }
                next = ordered_.next.data();
            }
            if (to & kHit) last = pos;
            if (to & kDead) return last;
            state = static_cast<int32_t>(to & ~kFlags);
            if (to & kIdle) { // only a fresh start is left, so no match has been found
                const size_t ahead = next_start(subject, length, pos + 1);
                if (ahead >= length) return kNoPosition;
                // The idle state carries the class of subject[pos]; a different byte
                // behind `ahead` needs the idle state of its own class.
                if (class_[subject[ahead - 1]] != class_[subject[pos]]) {
                    state = dfa_start(ordered_, class_[subject[ahead - 1]]);
                    if (state < 0) {
                        ordered_.usable = false;
                        return kNoPosition;
                    }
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

size_t Matcher::dfa_match_begin(const uint8_t* subject, size_t length, size_t start, size_t end) {
    int32_t state = dfa_start(reverse_, class_at(subject, length, end));
    if (state < 0) {
        reverse_.usable = false;
        return kNoPosition;
    }
    size_t best = kNoPosition;
    const uint32_t* next = reverse_.next.data();
    for (size_t pos = end; pos > start; --pos) {
        uint32_t to = next[size_t(state) * 256 + subject[pos - 1]];
        if (to & kFlags) {
            if (to == kUnbuilt) {
                to = dfa_build(reverse_, state, subject[pos - 1]);
                if (to == kUnbuilt) {
                    reverse_.usable = false;
                    return kNoPosition;
                }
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
    if (match_only(program_.tier))
        throw std::logic_error("tyran: this program was compiled for matching only");
    if (program_.tier == Tier::kSteps) return find_steps(subject, length, start, caps, slot_count);
    size_t begin;
    size_t end;
    if (program_.tier == Tier::kLiteral) {
        const std::string_view text(reinterpret_cast<const char*>(subject), length);
        begin = text.find(std::string_view(program_.literals.data(), program_.tier_arg), start);
        if (begin == std::string_view::npos) return false;
        end = begin + program_.tier_arg;
    } else {
        begin = start;
        while (begin < length && !in_class_[subject[begin]]) ++begin;
        if (begin >= length) return false;
        end = begin + 1;
        if (program_.tier_arg == 1)
            while (end < length && in_class_[subject[end]]) ++end;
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
    if (program_.tier != Tier::kGeneral) return find_fast(subject, length, start, caps, slot_count);
    if (prefilter_rejects(subject, length, start)) return false;
    if (ordered_.usable) {
        const size_t end = dfa_match_end(subject, length, start);
        if (ordered_.usable) {
            if (end == kNoPosition) return false;
            const size_t begin = reverse_.usable ? dfa_match_begin(subject, length, start, end) : kNoPosition;
            // A compiled program always agrees on the bounds; a decoded blob's
            // paths are not checked (see check_span), and its DFAs and step 3
            // could disagree.
            if (reverse_.usable) {
                if (begin == kNoPosition || begin > end)
                    throw std::runtime_error("tyran: malformed program: no match begins before the DFA's end");
                if (slot_count <= 2) {
                    if (slot_count == 2) {
                        caps[0] = begin;
                        caps[1] = end;
                    }
                    return true;
                }
                if (!find_anchored(subject, length, begin, end, caps, slot_count) || caps[0] != begin ||
                    caps[1] != end)
                    throw std::runtime_error(
                        "tyran: malformed program: step 3 and the DFAs disagree on the match");
                return true;
            }
            if (!find_bounded(subject, length, end, start, caps, slot_count) ||
                (slot_count >= 2 && caps[1] != end))
                throw std::runtime_error(
                    "tyran: malformed program: step 3 and the DFA disagree on the match end");
            return true;
        }
    }
    // An anchored pattern is tried at one position only, so a no-match row costs
    // the search little and the DFA pass would only add to rows that match.
    if (any_.usable && !program_.anchored_start && !dfa_may_match(subject, length, start))
        return false;
    return find_bounded(subject, length, length, start, caps, slot_count);
}

bool Matcher::find_bounded(const uint8_t* subject, size_t length, size_t limit, size_t start,
                           size_t* caps, uint32_t slot_count) {
    if (program_.insts.size() * (limit - start + 1) <= kBitStateBits)
        return find_backtrack(subject, length, limit, start, caps, slot_count, false);
    return find_nfa(subject, length, limit, start, caps, slot_count, false);
}

bool Matcher::find_anchored(const uint8_t* subject, size_t length, size_t begin, size_t limit,
                            size_t* caps, uint32_t slot_count) {
    if (program_.insts.size() * (limit - begin + 1) <= kBitStateBits)
        return find_backtrack(subject, length, limit, begin, caps, slot_count, true);
    return find_nfa(subject, length, limit, begin, caps, slot_count, true);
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
    if (any_.usable) {
        const bool may = dfa_may_match(subject, length, 0);
        if (any_.usable) return may;
    }
    return find_bounded(subject, length, length, 0, nullptr, 0);
}

// RE2::GlobalReplace's loop: an empty match directly after the previous match
// is not a match — one byte is copied through and the search moves on.
size_t Matcher::sweep(const uint8_t* subject, size_t length, std::string* out) {
    const uint32_t slots = out != nullptr ? template_slots_ : 2;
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
        pos = end;
        last_end = end;
        ++count;
    }
    if (out != nullptr && count != 0 && pos < length)
        out->append(reinterpret_cast<const char*>(subject) + pos, length - pos);
    return count;
}

size_t Matcher::count(const uint8_t* subject, size_t length) {
    return sweep(subject, length, nullptr);
}

bool Matcher::replace_all(const uint8_t* subject, size_t length, std::string& out) {
    return sweep(subject, length, &out) != 0;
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
