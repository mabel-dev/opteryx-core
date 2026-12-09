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
constexpr uint32_t kUnbuilt = 0xFFFFFFFFu;
constexpr uint32_t kSpecial = 0x80000000u; // the target ends a match or is dead
// Bounds the lazy DFA's memory (1 KiB of transitions per state). Past it the
// matcher stops using the DFA for the rest of its life.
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
    dfa_usable_ = true;
    for (const Inst& inst : program.insts)
        if (static_cast<Op>(inst.op) == Op::kAssert &&
            inst.arg != static_cast<uint8_t>(Assert::kBeginText) &&
            inst.arg != static_cast<uint8_t>(Assert::kEndText))
            dfa_usable_ = false;
    end_dfa_usable_ = dfa_usable_ && !program.anchored_start;
    restart_pc_ = static_cast<uint32_t>(count);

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

// Everything reachable from `kernel` without consuming a byte, at a position
// where ^ holds when `begin` and $ holds when `end`. Collects the byte-consuming
// pcs reached into `waiting` (when given); returns whether kMatch is reached.
bool Matcher::dfa_closure(const std::vector<uint32_t>& kernel, bool begin, bool end,
                          std::vector<uint32_t>* waiting) {
    if (++dfa_generation_ == 0) {
        std::fill(dfa_marks_.begin(), dfa_marks_.end(), 0u);
        dfa_generation_ = 1;
    }
    const Inst* insts = program_.insts.data();
    bool match = false;
    dfa_stack_.assign(kernel.begin(), kernel.end());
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
            if (inst.arg == static_cast<uint8_t>(Assert::kBeginText) ? begin : end)
                dfa_stack_.push_back(inst.x);
            break;
        case Op::kMatch:
            match = true;
            break;
        case Op::kByte:
        case Op::kClass:
            if (waiting != nullptr) waiting->push_back(pc);
            break;
        case Op::kFail:
            break;
        }
    }
    return match;
}

// The state for `kernel` (the pcs threads stand at), built on first sight.
// Returns -1 when building it would pass the state budget.
int32_t Matcher::dfa_state(std::vector<uint32_t>& kernel, bool begin) {
    std::sort(kernel.begin(), kernel.end());
    kernel.erase(std::unique(kernel.begin(), kernel.end()), kernel.end());
    dfa_key_.assign(1, begin ? '\1' : '\0');
    dfa_key_.append(reinterpret_cast<const char*>(kernel.data()), kernel.size() * sizeof(uint32_t));
    const auto known = dfa_index_.find(dfa_key_);
    if (known != dfa_index_.end()) return known->second;
    if (dfa_states_.size() >= kMaxDfaStates) return -1;

    DState state{};
    state.waiting_begin = static_cast<uint32_t>(dfa_waiting_.size());
    std::vector<uint32_t> waiting;
    state.match_now = dfa_closure(kernel, begin, false, &waiting);
    state.match_end = state.match_now || dfa_closure(kernel, begin, true, nullptr);
    state.waiting_count = static_cast<uint32_t>(waiting.size());
    state.dead = waiting.empty() && !state.match_end && program_.anchored_start;
    dfa_waiting_.insert(dfa_waiting_.end(), waiting.begin(), waiting.end());

    const int32_t id = static_cast<int32_t>(dfa_states_.size());
    dfa_states_.push_back(state);
    dfa_next_.resize(dfa_next_.size() + 256, kUnbuilt);
    dfa_index_.emplace(dfa_key_, id);
    return id;
}

int32_t Matcher::dfa_step(int32_t from, uint8_t byte) {
    const Inst* insts = program_.insts.data();
    const DState state = dfa_states_[from];
    dfa_kernel_.clear();
    for (uint32_t i = 0; i < state.waiting_count; ++i) {
        const Inst& inst = insts[dfa_waiting_[state.waiting_begin + i]];
        const bool takes = static_cast<Op>(inst.op) == Op::kByte ? byte == inst.arg
                                                                 : program_.classes[inst.y].has(byte);
        if (takes) dfa_kernel_.push_back(inst.x);
    }
    if (!program_.anchored_start) dfa_kernel_.push_back(0); // a match may begin at the next byte
    const int32_t to = dfa_state(dfa_kernel_, false);
    if (to < 0) return to;
    const DState& target = dfa_states_[to];
    dfa_next_[size_t(from) * 256 + byte] =
        static_cast<uint32_t>(to) | (target.match_now || target.dead ? kSpecial : 0u);
    return to;
}

bool Matcher::dfa_may_match(const uint8_t* subject, size_t length, size_t start) {
    const int at_begin = start == 0 ? 1 : 0;
    int32_t state = dfa_start_[at_begin];
    if (state < 0) {
        dfa_kernel_.assign(1, 0);
        state = dfa_state(dfa_kernel_, at_begin == 1);
        if (state < 0) {
            dfa_usable_ = false;
            return true;
        }
        dfa_start_[at_begin] = state;
    }
    if (dfa_states_[state].match_now) return true;
    if (dfa_states_[state].dead) return false;
    // Unanchored, in the state no thread has left: skip to where a match can begin.
    int32_t idle = -2;
    if (!program_.anchored_start && can_skip_) {
        if (dfa_start_[0] < 0) {
            dfa_kernel_.assign(1, 0);
            dfa_start_[0] = dfa_state(dfa_kernel_, false);
        }
        idle = dfa_start_[0] < 0 ? -2 : dfa_start_[0];
    }
    const uint32_t* next = dfa_next_.data();
    for (size_t pos = start; pos < length; ++pos) {
        if (state == idle) {
            pos = next_start(subject, length, pos);
            if (pos >= length) break;
        }
        uint32_t to = next[size_t(state) * 256 + subject[pos]];
        if (to & kSpecial) {
            if (to == kUnbuilt) {
                const int32_t built = dfa_step(state, subject[pos]);
                if (built < 0) {
                    dfa_usable_ = false;
                    return true;
                }
                next = dfa_next_.data(); // dfa_step may have grown the table
                to = next[size_t(state) * 256 + subject[pos]];
            }
            state = static_cast<int32_t>(to & ~kSpecial);
            if (to & kSpecial) {
                if (dfa_states_[state].match_now) return true;
                if (dfa_states_[state].dead) return false;
            }
            continue;
        }
        state = static_cast<int32_t>(to);
    }
    return dfa_states_[state].match_end;
}

// The ordered DFA's closure: `kernel` in priority order, each entry followed
// depth-first as Matcher::add does (Split's x before y; first sight of a pc
// wins). kRestart (restart_pc_) stands for "a match may begin here": it expands
// to pc 0 and stays in the list, last. Reaching kMatch ends the walk: every pc
// not yet listed is lower priority than that match and can no longer win.
// Collects the byte-consuming pcs, and kRestart, into `waiting` when given.
bool Matcher::end_closure(const std::vector<uint32_t>& kernel, bool begin, bool end,
                          std::vector<uint32_t>* waiting) {
    if (++dfa_generation_ == 0) {
        std::fill(dfa_marks_.begin(), dfa_marks_.end(), 0u);
        dfa_generation_ = 1;
    }
    const Inst* insts = program_.insts.data();
    for (const uint32_t entry : kernel) {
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
                if (inst.arg == static_cast<uint8_t>(Assert::kBeginText) ? begin : end)
                    dfa_stack_.push_back(inst.x);
                break;
            case Op::kMatch:
                return true;
            case Op::kByte:
            case Op::kClass:
                if (waiting != nullptr) waiting->push_back(pc);
                break;
            case Op::kFail:
                break;
            }
        }
        if (entry == restart_pc_ && waiting != nullptr) waiting->push_back(restart_pc_);
    }
    return false;
}

// The state whose threads stand at `kernel`, in priority order; built on first
// sight. States are keyed by what the closure leaves (the flags and the ordered
// waiting list), so kernels that close to the same threads share one state.
// -1 when building it would pass the budget.
int32_t Matcher::end_state(const std::vector<uint32_t>& kernel, bool begin) {
    end_scratch_.clear();
    const bool match = end_closure(kernel, begin, false, &end_scratch_);
    const bool match_end = match || end_closure(kernel, begin, true, nullptr);
    dfa_key_.assign(1, static_cast<char>((match ? 1 : 0) | (match_end ? 2 : 0)));
    dfa_key_.append(reinterpret_cast<const char*>(end_scratch_.data()),
                    end_scratch_.size() * sizeof(uint32_t));
    const auto known = end_index_.find(dfa_key_);
    if (known != end_index_.end()) return known->second;
    if (end_states_.size() >= kMaxDfaStates) return -1;

    EState state{};
    state.waiting_begin = static_cast<uint32_t>(end_waiting_.size());
    state.waiting_count = static_cast<uint32_t>(end_scratch_.size());
    state.match = match;
    state.match_end = match_end;
    end_waiting_.insert(end_waiting_.end(), end_scratch_.begin(), end_scratch_.end());

    const int32_t id = static_cast<int32_t>(end_states_.size());
    end_states_.push_back(state);
    end_next_.resize(end_next_.size() + 256, kUnbuilt);
    end_index_.emplace(dfa_key_, id);
    return id;
}

int32_t Matcher::end_step(int32_t from, uint8_t byte) {
    const Inst* insts = program_.insts.data();
    const EState state = end_states_[from];
    dfa_kernel_.clear();
    for (uint32_t i = 0; i < state.waiting_count; ++i) {
        const uint32_t pc = end_waiting_[state.waiting_begin + i];
        if (pc == restart_pc_) {
            dfa_kernel_.push_back(restart_pc_);
            continue;
        }
        const Inst& inst = insts[pc];
        const bool takes = static_cast<Op>(inst.op) == Op::kByte ? byte == inst.arg
                                                                 : program_.classes[inst.y].has(byte);
        if (takes) dfa_kernel_.push_back(inst.x);
    }
    const int32_t to = end_state(dfa_kernel_, false);
    if (to < 0) return to;
    const EState& target = end_states_[to];
    end_next_[size_t(from) * 256 + byte] =
        static_cast<uint32_t>(to) | (target.match || target.waiting_count == 0 ? kSpecial : 0u);
    return to;
}

size_t Matcher::dfa_match_end(const uint8_t* subject, size_t length, size_t start) {
    const int at_begin = start == 0 ? 1 : 0;
    if (end_start_[at_begin] < 0) {
        dfa_kernel_.assign(1, restart_pc_);
        end_start_[at_begin] = end_state(dfa_kernel_, at_begin == 1);
        if (end_start_[at_begin] < 0) {
            end_dfa_usable_ = false;
            return kNoPosition;
        }
    }
    if (end_idle_ < 0 && can_skip_) {
        dfa_kernel_.assign(1, restart_pc_);
        end_idle_ = end_state(dfa_kernel_, false);
        if (end_idle_ < 0) {
            end_dfa_usable_ = false;
            return kNoPosition;
        }
    }
    int32_t state = end_start_[at_begin];
    size_t last = end_states_[state].match ? start : kNoPosition;
    const uint32_t* next = end_next_.data();
    size_t pos = start;
    for (; pos < length; ++pos) {
        // Only kRestart left and no empty match possible: jump to where one can begin.
        if (state == end_idle_) {
            pos = next_start(subject, length, pos);
            if (pos >= length) break;
        }
        uint32_t to = next[size_t(state) * 256 + subject[pos]];
        if (to == kUnbuilt) {
            if (end_step(state, subject[pos]) < 0) {
                end_dfa_usable_ = false;
                return kNoPosition;
            }
            next = end_next_.data(); // end_step may have grown the table
            to = next[size_t(state) * 256 + subject[pos]];
        }
        state = static_cast<int32_t>(to & ~kSpecial);
        if (to & kSpecial) {
            const EState& reached = end_states_[state];
            if (reached.match) last = pos + 1;
            if (reached.waiting_count == 0) { // no thread waits on a byte
                // but one may stand at `$`: it matches if this was the last byte
                if (pos + 1 == length && reached.match_end) last = length;
                return last;
            }
        }
    }
    if (pos >= length && end_states_[state].match_end) last = length;
    return last;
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
    if (end_dfa_usable_) {
        const size_t end = dfa_match_end(subject, length, start);
        if (end_dfa_usable_) {
            if (end == kNoPosition) return false;
            // Step 3 only fills in the groups of the match the DFA found. A compiled
            // program always agrees; a decoded blob's paths are not checked (see
            // check_span), and one that saves slot 1 mid-way would not.
            if (!find_bounded(subject, length, end, start, caps, slot_count) ||
                (slot_count >= 2 && caps[1] != end))
                throw std::runtime_error(
                    "tyran: malformed program: step 3 and the DFA disagree on the match end");
            return true;
        }
    }
    // An anchored pattern is tried at one position only, so a no-match row costs
    // the search little and the DFA pass would only add to rows that match.
    if (dfa_usable_ && !program_.anchored_start && !dfa_may_match(subject, length, start))
        return false;
    return find_bounded(subject, length, length, start, caps, slot_count);
}

bool Matcher::find_bounded(const uint8_t* subject, size_t length, size_t limit, size_t start,
                           size_t* caps, uint32_t slot_count) {
    if (program_.insts.size() * (limit - start + 1) <= kBitStateBits)
        return find_backtrack(subject, length, limit, start, caps, slot_count);
    return find_nfa(subject, length, limit, start, caps, slot_count);
}

bool Matcher::find_backtrack(const uint8_t* subject, size_t length, size_t limit, size_t start,
                             size_t* caps, uint32_t slot_count) {
    const size_t width = limit - start + 1;
    visited_.assign((program_.insts.size() * width + 63) / 64, 0);
    trial_.assign(slot_count, kNoPosition);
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
                       size_t* caps, uint32_t slot_count) {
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
        if (!found && current->size == 0 && can_skip_ && !program_.anchored_start) {
            const size_t skipped_to = next_start(subject, limit, pos);
            if (skipped_to >= limit) break;
            // The list's marks belong to `pos`: an instruction tried there (an
            // assertion that failed) may hold at the new position.
            if (skipped_to != pos) clear(*current);
            pos = skipped_to;
        }
        // A match may begin here, at lower priority than every thread already
        // running — but not once a match has been found (leftmost wins).
        if (!found && (!program_.anchored_start || pos == 0))
            add(*current, 0, subject, length, pos, seed_.data());
        if (current->size == 0 && (found || program_.anchored_start)) break;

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
    if (dfa_usable_) {
        const bool may = dfa_may_match(subject, length, 0);
        if (dfa_usable_) return may;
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
