#pragma once
// tyran matcher — executes a Program over one byte string at a time.
//
// The general tier answers in up to three steps, cheapest first:
//   1. prefilter — a subject without the pattern's required literal cannot match;
//   2. lazy DFAs — states built from the program as the data visits them. One
//      says whether there is a match at all (is_match ends here). For find, an
//      ordered one finds where the leftmost-first match ends, and one run
//      backwards from there finds where it begins. Every assertion is settled
//      in the DFA: a state carries the class of the byte behind it and takes
//      its closure when the byte ahead arrives;
//   3. captures, over the match the DFAs found: a depth-first search in
//      priority order that records every (instruction, position) it has tried,
//      so it never tries one twice (RE2's BitState), when insts x span fits its
//      bitmap; otherwise a thread-list simulation in priority order. Skipped
//      when the caller wants no group. An anchored pattern skips the DFAs:
//      step 3 tries its one position.
// Linear in the subject length for a given program, no backtracking, and it
// gives RE2's answer (leftmost match, first alternative wins, greedy unless
// written lazy). In a loop whose body can match empty it gives Perl's: an
// iteration that matches empty ends the loop (compile.cpp, empty_ending_loop).
//
// A Matcher owns its scratch memory, so use one per worker thread. It borrows
// the Program, which must outlive it.

#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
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
    // A lazy DFA. A state is the threads standing at a position BEFORE their
    // closure, and the class (kClassOther/Word/Newline/Edge) of the byte on its
    // far side: behind it going forward, ahead of it in reverse. The closure is
    // taken when the byte on the near side is known, so \b, \B and the line
    // anchors are settled with both neighbours in view. A program without those
    // assertions maps every byte to one class, and its states do not multiply.
    struct Dfa {
        enum class Kind : uint8_t {
            kAny,     // forward, unordered: is there a match?
            kOrdered, // forward, leftmost-first: where does the match end?
            kReverse, // backward from a match end: where does it begin?
        };
        struct State {
            uint32_t kernel_begin; // into kernels
            uint32_t kernel_count;
            uint8_t cls;           // the far side's class
        };
        struct Closure {
            uint32_t waiting_begin; // into waiting; kUnknown until taken
            uint32_t waiting_count;
            bool hit; // forward: a match ends here; reverse: a match may begin here
        };
        Kind kind = Kind::kAny;
        std::vector<State> states;
        std::vector<Closure> closures; // 4 per state, by the near side's class
        std::vector<uint32_t> kernels;
        std::vector<uint32_t> waiting;
        // 256 per state: the target, with kHit / kDead / kIdle; kUnbuilt until
        // first taken. One load and one test per byte.
        std::vector<uint32_t> next;
        std::unordered_map<std::string, int32_t> index;
        int32_t start[4] = {-1, -1, -1, -1}; // by the far side's class
    };


    // Step 3, depth-first with a visited bitmap: for spans that fit kBitStateBits.
    // Step 3 consumes no byte at or past `limit` (the match end the ordered DFA
    // found, else `length`); assertions are still judged against `length`.
    // `anchored`: try a match beginning at `start` only.
    bool find_backtrack(const uint8_t* subject, size_t length, size_t limit, size_t start,
                        size_t* caps, uint32_t slot_count, bool anchored);
    bool backtrack_from(const uint8_t* subject, size_t length, size_t limit, size_t begin,
                        size_t start, size_t width, size_t* caps, uint32_t slot_count);
    // Step 3, the thread-list simulation.
    bool find_nfa(const uint8_t* subject, size_t length, size_t limit, size_t start, size_t* caps,
                  uint32_t slot_count, bool anchored);
    // BitState when the span fits, else the thread-list simulation.
    bool find_bounded(const uint8_t* subject, size_t length, size_t limit, size_t start,
                      size_t* caps, uint32_t slot_count);
    bool prefilter_rejects(const uint8_t* subject, size_t length, size_t start) const;
    // First position >= pos where a match could begin; `length` when there is none.
    size_t next_start(const uint8_t* subject, size_t length, size_t pos) const;
    // Step 2: false when no match lies in subject[start, length). True when one
    // does.
    bool dfa_may_match(const uint8_t* subject, size_t length, size_t start);
    // Where the leftmost-first match found from `start` ends; kNoPosition when
    // there is none.
    size_t dfa_match_end(const uint8_t* subject, size_t length, size_t start);
    // Where the match ending at `end` begins: the first position >= `start` a
    // match can begin at and run to `end`, which is the leftmost-first match's
    // beginning.
    size_t dfa_match_begin(const uint8_t* subject, size_t length, size_t start, size_t end);
    // The state for `kernel` at `cls`, built on first sight; -1 when the DFA is full.
    int32_t dfa_state(Dfa& dfa, std::vector<uint32_t>& kernel, uint8_t cls);
    // The start state for the far side's class; flushes the DFA when full.
    int32_t dfa_start(Dfa& dfa, uint8_t cls);
    // Drops every state: the DFA starts over.
    void dfa_flush(Dfa& dfa);
    // `state`'s closure when the near side's class is `near`, taken on first use.
    Dfa::Closure dfa_closure(Dfa& dfa, int32_t state, uint8_t near);
    // Builds and returns `state`'s transition on `byte`. When the DFA is full it is
    // flushed first: the target is valid, `state` is not.
    uint32_t dfa_build(Dfa& dfa, int32_t state, uint8_t byte);
    void build_reverse();
    // The class of the byte before / at `pos`, kClassEdge past either end.
    uint8_t class_before(const uint8_t* subject, size_t pos) const;
    uint8_t class_at(const uint8_t* subject, size_t length, size_t pos) const;
    // Step 3 run only from `begin`, over a match known to end at `limit`.
    bool find_anchored(const uint8_t* subject, size_t length, size_t begin, size_t limit,
                       size_t* caps, uint32_t slot_count);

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

    // The lazy DFAs (see Dfa), each with its own budget (kMaxDfaStates).
    Dfa any_;
    Dfa ordered_;
    Dfa reverse_;
    uint32_t restart_pc_ = 0; // kOrdered's sentinel for "a match may begin here": insts.size()
    uint8_t class_[256] = {}; // the DFAs' byte classes: all kClassOther without \b, \B, (?m)
    // kReverse's graph: the instructions that reach each pc without consuming a
    // byte (with the assertion they need, 0 for none), and those that reach it
    // by consuming one.
    // by consuming one. Flat, indexed by rev_*_at_[pc] .. [pc + 1]; built on the
    // first match begin asked for (build_reverse).
    std::vector<uint32_t> rev_eps_at_;
    std::vector<std::pair<uint32_t, uint8_t>> rev_eps_;
    std::vector<uint32_t> rev_consumers_at_;
    std::vector<uint32_t> rev_consumers_;
    std::vector<uint32_t> match_pcs_;
    std::vector<uint32_t> dfa_marks_;
    uint32_t dfa_generation_ = 0;
    std::vector<uint32_t> dfa_stack_;
    std::vector<uint32_t> dfa_kernel_;
    std::string dfa_key_;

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
