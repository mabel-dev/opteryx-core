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
//   3. captures, over the match the DFAs found: for a one-pass program (every
//      byte is taken by at most one instruction, reached by one path) one walk
//      of the match that reads them off (RE2's OnePass); otherwise a depth-first
//      search in priority order that records every (instruction, position) it
//      has tried, so it never tries one twice (RE2's BitState), when insts x
//      span fits its bitmap; otherwise a thread-list simulation in priority
//      order. Skipped when the caller wants no group. A one-pass pattern
//      anchored at the start needs only that walk, from offset 0.
//      One whose matches all begin with the same text (`\[\[([^\]]+)\]\]`) needs
//      only that walk too, from each place the text occurs (find_leading); when
//      the walks keep failing the DFAs take over, so it stays linear.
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

#include "tyran/class_scan.h"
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

    // First match with every group: fills `caps` with 2 * (group_count + 1) slots,
    // laid out as find's. False when there is no match.
    bool search(const uint8_t* subject, size_t length, std::vector<size_t>& caps);

    // Every non-overlapping match, the ones count counts: appends each match's
    // 2 * (group_count + 1) slots to `spans`. Returns the number of matches.
    size_t find_all(const uint8_t* subject, size_t length, std::vector<size_t>& spans);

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
        bool outgrown = false; // past kMaxWideStates: the next walk is by byte class
        bool compact = false;  // its rows are by byte class
        std::vector<State> states;
        std::vector<Closure> closures; // 4 per state, by the near side's class
        std::vector<uint32_t> kernels;
        std::vector<uint32_t> waiting;
        // 256 per state: the target, with kHit / kDead / kIdle; kUnbuilt until
        // first taken. One load and one test per byte. compact: 1 << byte_shift_, by byte class.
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
    // there is none. `floor`: a position the match begins at or after (the last
    // one where only a fresh start was alive), so the reverse scan stops there.
    size_t dfa_match_end(const uint8_t* subject, size_t length, size_t start, size_t& floor);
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
    // Starts the DFA over with rows by byte class, unless it has them.
    void make_compact(Dfa& dfa);
    template <bool Compact>
    [[gnu::always_inline]] bool may_match(const uint8_t* subject, size_t length, size_t start);
    [[gnu::noinline]] bool compact_may_match(const uint8_t* subject, size_t length, size_t start);
    template <bool Compact>
    [[gnu::always_inline]] size_t match_end(const uint8_t* subject, size_t length, size_t start, size_t& floor);
    [[gnu::noinline]] size_t compact_match_end(const uint8_t* subject, size_t length, size_t start, size_t& floor);
    template <bool Compact>
    [[gnu::always_inline]] size_t match_begin(const uint8_t* subject, size_t length, size_t start, size_t end);
    [[gnu::noinline]] size_t compact_match_begin(const uint8_t* subject, size_t length, size_t start, size_t end);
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
    bool find_at_end(const uint8_t* subject, size_t length, size_t start, size_t* caps, uint32_t slot_count);
    // find's step 3 for a match the DFAs found ending at `end`, beginning at or
    // after `floor`.
    bool find_groups(const uint8_t* subject, size_t length, size_t floor, size_t end, size_t* caps,
                     uint32_t slot_count);
    // Builds onepass_; false when the program is not one-pass (or too large).
    bool build_onepass();
    // find_anchored for a one-pass program: one step per byte of [begin, limit).
    bool find_onepass(const uint8_t* subject, size_t length, size_t begin, size_t limit,
                      size_t* caps, uint32_t slot_count) const;

    // find for a program anchored at the start, and its one-pass walk.
    bool find_at_start(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                       uint32_t slot_count);
    // The leftmost-first match beginning at `begin`; `reached`: where the walk stopped.
    bool find_onepass_first(const uint8_t* subject, size_t length, size_t begin, size_t* caps,
                            uint32_t slot_count, size_t& reached);
    // find for a one-pass program whose matches begin with known text.
    bool find_leading(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                      uint32_t slot_count);
    // `MayBeOutgrown`: a DFA may have asked for rows by byte class.
    template <bool MayBeOutgrown>
    [[gnu::always_inline]] bool find_general(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                      uint32_t slot_count);

    // The step tier's find: only at offset 0, and every match spans the subject.
    bool find_steps(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                    uint32_t slot_count) const;
    // The literal and class-run tiers' find: no groups, never an empty match.
    bool find_fast(const uint8_t* subject, size_t length, size_t start, size_t* caps,
                   uint32_t slot_count);
    void clear(ThreadList& list);
    // The loop count, replace_all and find_all share; `out` and `spans` are null
    // when only counting, and at most one is set.
    size_t sweep(const uint8_t* subject, size_t length, std::string* out,
                 std::vector<size_t>* spans);
    // check_span on every group of the match in caps[0 .. slots).
    void check_groups(const size_t* caps, uint32_t slots, size_t length) const;
    void add(ThreadList& list, uint32_t pc, const uint8_t* subject, size_t length, size_t pos,
             size_t* caps);

    const Program& program_;
    ClassScan members_; // class-run tier: classes[0]
    table::DfaProgram table_{};                  // kTable tier: points into program_.walk
    literal_program::LikeProgram literal_program_{}; // kLiteralProgram tier
    // Step tier: each literal of up to 8 bytes as a little-endian word and the
    // mask of its bytes, so one load and compare tests it where 8 bytes remain.
    std::vector<uint64_t> step_word_;
    std::vector<uint64_t> step_mask_;

    // Where a match can begin: no empty match, and its first byte is in first_.
    bool can_skip_ = false;
    // find goes to find_fast: any tier but the general one, or a pattern anchored
    // at either end. One flag, because a second test in find costs `a*` 7%.
    bool find_fast_;
    bool leads_ = false; // find tries a one-pass walk from each place next_start gives
    int first_single_ = -1; // the only such byte, or -1
    ClassScan first_;
    // Text every match has lead_at_ bytes in: next_start looks for it (empty: none known).
    std::string lead_;
    bool lead_folded_ = false; // it is lower case and occurs in either case
    size_t lead_at_ = 0;
    bool prefilter_ = false; // prefilter_rejects has something to look for

    // The lazy DFAs (see Dfa), each with its own budget (kMaxDfaStates).
    Dfa any_;
    Dfa ordered_;
    Dfa reverse_;
    uint8_t byte_class_[256] = {}; // bytes no instruction or assertion tells apart share a class
    uint32_t byte_classes_ = 1;
    uint32_t byte_shift_ = 0; // compact rows are the next power of two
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

    // One-pass step 3. A node is a pc a match reaches after consuming a byte
    // (node 0: pc 0); from each, the path that takes a byte is unique, so it is
    // one action: the captures it saves, the assertions it needs, the next node.
    // Built on the first find_anchored that wants groups.
    struct OnePassAction {
        uint32_t next;       // the row of the node after the byte (a match action: unused)
        uint32_t save_begin; // into onepass_saves_
        uint32_t save_count;
        uint32_t asserts;    // bit k: Assert kind k must hold where the action is taken
        // Against its node's own match (find_onepass_first):
        bool below_match;    // that match is preferred to taking the byte
        bool outranks_match; // there is none, or the byte leads for certain to a preferred one
    };
    bool onepass_holds(const OnePassAction& act, const uint8_t* subject, size_t length, size_t pos) const;
    void onepass_save(const OnePassAction& act, size_t pos, size_t* caps, uint32_t slot_count) const;
    enum class OnePass : uint8_t { kUnbuilt, kYes, kNo };
    OnePass onepass_ = OnePass::kUnbuilt;
    bool onepass_runs_on_ = false; // a node without a match loops on most bytes (`^[^?]*`)
    std::vector<int32_t> onepass_table_; // row + class -> action, or kPlainMove (| kRunsOn) | row; -1: no match
    std::vector<int32_t> onepass_match_; // building only: per node, the action that reaches kMatch, or -1
    std::vector<OnePassAction> onepass_actions_;
    std::vector<uint32_t> onepass_saves_; // capture slots, in the order the path saves them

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
