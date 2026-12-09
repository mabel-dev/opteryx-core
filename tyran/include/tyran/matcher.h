#pragma once
// tyran matcher — executes a Program over one byte string at a time.
//
// The general tier answers in up to three steps, cheapest first:
//   1. prefilter — a subject without the pattern's required literal cannot match;
//   2. lazy DFA — states built from the program as the data visits them say
//      whether there is a match at all, without tracking captures. is_match
//      ends here; find uses it to reject a subject that has no match;
//   3. match boundaries and captures: a depth-first search in priority order
//      that records every (instruction, position) it has tried, so it never
//      tries one twice (RE2's BitState), when insts x subject fits its bitmap;
//      otherwise a thread-list simulation in priority order. Both jump over
//      positions where no match can begin.
// Linear in the subject length for a given program, no backtracking, and it
// gives RE2's answer (leftmost match, first alternative wins, greedy unless
// written lazy).
//
// A Matcher owns its scratch memory, so use one per worker thread. It borrows
// the Program, which must outlive it.

#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "tyran/literal_program.h"
#include "tyran/program.h"
#include "tyran/table_walk.h"

namespace tyran {

inline constexpr size_t kNoPosition = static_cast<size_t>(-1);

class Matcher {
public:
    explicit Matcher(const Program& program);

    // True when the pattern matches anywhere in the subject. The only question a
    // match-only tier (see tyran::match_only) answers: on those tiers the methods
    // below throw std::logic_error.
    bool is_match(const uint8_t* subject, size_t length);

    // Leftmost-first match beginning at or after `start`, judged against the
    // whole subject (so `^` only holds at offset 0). On success fills
    // caps[0 .. slot_count): caps[2g] / caps[2g+1] bound group g, group 0 being
    // the whole match; a group that took no part is kNoPosition.
    bool find(const uint8_t* subject, size_t length, size_t start, size_t* caps,
              uint32_t slot_count);

    // Number of non-overlapping matches — the replacements replace_all makes.
    size_t count(const uint8_t* subject, size_t length);

    // Replaces every non-overlapping match with the program's template. Returns
    // false and leaves `out` alone when nothing matched (the answer is then the
    // subject itself); otherwise appends the result to `out`.
    bool replace_all(const uint8_t* subject, size_t length, std::string& out);

    // First match's `group`. False when there is no match. When the match did
    // not use the group, returns true with `begin` == kNoPosition.
    bool extract(const uint8_t* subject, size_t length, uint32_t group, size_t& begin,
                 size_t& size);

private:
    struct ThreadList {
        std::vector<uint32_t> pcs;
        std::vector<size_t> caps;     // size * slot_count_
        std::vector<uint32_t> marks;  // marks[pc] == generation: pc already listed
        uint32_t size = 0;
        uint32_t generation = 0;
    };
    struct Pending {
        uint32_t pc;
        uint32_t slot; // kNoSlot: explore pc; otherwise restore caps[slot] = saved
        size_t saved;
    };
    struct EState {
        uint32_t waiting_begin; // into end_waiting_: in priority order, kRestart last if kept
        uint32_t waiting_count;
        bool match;     // the closure reached kMatch: a match ends here, lower priority cut
        bool match_end; // a match ends here if this is the end of the subject
    };
    struct DState {
        uint32_t waiting_begin; // into dfa_waiting_: the byte-consuming pcs reached
        uint32_t waiting_count;
        bool match_now; // a match ends here
        bool match_end; // a match ends here if this is the end of the subject
        bool dead;      // no match can follow
    };

    // Step 3, depth-first with a visited bitmap: for spans that fit kBitStateBits.
    // Step 3 consumes no byte at or past `limit` (the match end the ordered DFA
    // found, else `length`); assertions are still judged against `length`.
    bool find_backtrack(const uint8_t* subject, size_t length, size_t limit, size_t start,
                        size_t* caps, uint32_t slot_count);
    bool backtrack_from(const uint8_t* subject, size_t length, size_t limit, size_t begin,
                        size_t start, size_t width, size_t* caps, uint32_t slot_count);
    // Step 3, the thread-list simulation.
    bool find_nfa(const uint8_t* subject, size_t length, size_t limit, size_t start, size_t* caps,
                  uint32_t slot_count);
    // BitState when the span fits, else the thread-list simulation.
    bool find_bounded(const uint8_t* subject, size_t length, size_t limit, size_t start,
                      size_t* caps, uint32_t slot_count);
    bool prefilter_rejects(const uint8_t* subject, size_t length, size_t start) const;
    // First position >= pos where a match could begin; `length` when there is none.
    size_t next_start(const uint8_t* subject, size_t length, size_t pos) const;
    // Step 2: false when no match lies in subject[start, length). True when one
    // does, or when the DFA outgrew its budget (dfa_usable_ is then false).
    bool dfa_may_match(const uint8_t* subject, size_t length, size_t start);
    bool dfa_closure(const std::vector<uint32_t>& kernel, bool begin, bool end,
                     std::vector<uint32_t>* waiting);
    int32_t dfa_state(std::vector<uint32_t>& kernel, bool begin);
    int32_t dfa_step(int32_t state, uint8_t byte);
    // The ordered (leftmost-first) DFA: where the leftmost-first match found
    // from `start` ends; kNoPosition when there is none. Sets end_dfa_usable_
    // false and returns kNoPosition when it outgrows its budget.
    size_t dfa_match_end(const uint8_t* subject, size_t length, size_t start);
    bool end_closure(const std::vector<uint32_t>& kernel, bool begin, bool end,
                     std::vector<uint32_t>* waiting);
    int32_t end_state(const std::vector<uint32_t>& kernel, bool begin);
    int32_t end_step(int32_t state, uint8_t byte);

    // The step tier's find: only at offset 0, and every match spans the subject.
    bool find_steps(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                    uint32_t slot_count) const;
    // The literal and class-run tiers' find: no groups, never an empty match.
    bool find_fast(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                   uint32_t slot_count);
    void clear(ThreadList& list);
    // The loop count and replace_all share; `out` is null when only counting.
    size_t sweep(const uint8_t* subject, size_t length, std::string* out);
    void add(ThreadList& list, uint32_t pc, const uint8_t* subject, size_t length, size_t pos,
             size_t* caps);

    const Program& program_;
    uint8_t in_class_[256] = {}; // class-run tier: 1 for a member of classes[0]
    table::DfaProgram table_{};                  // kTable tier: points into program_.walk
    literal_program::LikeProgram literal_program_{}; // kLiteralProgram tier
    // Step tier: each literal of up to 8 bytes as a little-endian word and the
    // mask of its bytes, so one load and compare tests it where 8 bytes remain.
    std::vector<uint64_t> step_word_;
    std::vector<uint64_t> step_mask_;

    // Where a match can begin: no empty match, and its first byte is in first_.
    bool can_skip_ = false;
    int first_single_ = -1; // the only such byte, or -1
    uint8_t first_[256] = {};

    // Lazy DFA, for programs whose only assertions are ^ and $ of the text.
    bool dfa_usable_ = false;
    std::vector<DState> dfa_states_;
    // 256 per state: the target state, its top bit set when the target ends a
    // match or is dead; kUnbuilt until first taken. One test per byte.
    std::vector<uint32_t> dfa_next_;
    std::vector<uint32_t> dfa_waiting_;
    std::unordered_map<std::string, int32_t> dfa_index_;
    int32_t dfa_start_[2] = {-1, -1}; // [1]: at offset 0, where ^ holds
    std::vector<uint32_t> dfa_marks_;
    uint32_t dfa_generation_ = 0;
    std::vector<uint32_t> dfa_stack_;
    std::vector<uint32_t> dfa_kernel_;
    std::string dfa_key_;

    // Ordered DFA, for unanchored programs the lazy DFA takes. Its own budget.
    bool end_dfa_usable_ = false;
    uint32_t restart_pc_ = 0; // the sentinel for "a match may begin here": insts.size()
    std::vector<EState> end_states_;
    // 256 per state: the target, kSpecial set when it is a match state or has
    // no thread left; kUnbuilt until first taken.
    std::vector<uint32_t> end_next_;
    std::vector<uint32_t> end_waiting_;
    std::unordered_map<std::string, int32_t> end_index_;
    int32_t end_start_[2] = {-1, -1}; // [1]: at offset 0, where ^ holds
    int32_t end_idle_ = -1;           // the state holding only kRestart, past offset 0
    std::vector<uint32_t> end_scratch_; // end_state's closure, before it is known new

    // find_backtrack: one bit per (instruction, position), and its job stack.
    std::vector<uint64_t> visited_;
    std::vector<Pending> jobs_;
    std::vector<size_t> trial_; // the captures of the path being tried
    ThreadList lists_[2];
    std::vector<Pending> stack_;
    std::vector<size_t> seed_;     // caps of a thread starting at the current position
    std::vector<size_t> matched_;  // caps buffer for count / replace_all / extract
    uint32_t slot_count_ = 0;      // slots tracked by the find in progress
    uint32_t template_slots_ = 2;  // slots replace_all needs
};

} // namespace tyran
