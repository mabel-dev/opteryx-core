#pragma once
// tyran program — the compiled form of one regex (and, for replace, its
// template). Produced by tyran::compile at plan time, serialized to a blob,
// decoded once per query, executed by tyran::Matcher.
//
// Runtime half: depends on nothing but the C++ standard library.

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace tyran {

enum class Op : uint8_t {
    kByte = 1,   // arg = byte to consume            -> x
    kClass = 2,  // y = index into Program::classes  -> x
    kSplit = 3,  // try x first, then y
    kJump = 4,   // -> x
    kSave = 5,   // y = capture slot, records the position -> x
    kAssert = 6, // arg = Assert kind, consumes nothing    -> x
    kFail = 7,   // the thread dies
    kMatch = 8,
};

enum class Assert : uint8_t {
    kBeginText = 1,
    kEndText = 2,
    kBeginLine = 3,
    kEndLine = 4,
    kWordBoundary = 5,
    kNotWordBoundary = 6,
};

struct Inst {
    uint8_t op;
    uint8_t arg;
    uint16_t reserved;
    uint32_t x;
    uint32_t y;
};
static_assert(sizeof(Inst) == 12, "Inst is part of the blob format");

struct ByteSet {
    uint64_t words[4];
    bool has(uint8_t b) const { return (words[b >> 6] >> (b & 63)) & 1; }
    void add(uint8_t b) { words[b >> 6] |= uint64_t{1} << (b & 63); }
};
static_assert(sizeof(ByteSet) == 32, "ByteSet is part of the blob format");

// One piece of a replacement template: literal bytes, or a capture group.
struct Segment {
    uint32_t group;  // kLiteralSegment, or the group number (0 = whole match)
    uint32_t offset; // into Program::literals (literal segments only)
    uint32_t length;
};
static_assert(sizeof(Segment) == 12, "Segment is part of the blob format");

inline constexpr uint32_t kLiteralSegment = 0xFFFFFFFFu;
inline constexpr uint32_t kMaxInsts = 100000;
// Bound on insts x capture slots, which sizes the matcher's thread lists.
inline constexpr uint64_t kMaxThreadSlots = 4000000;

// Which execution tier the compiler chose. One per pattern, fixed at plan time.
// Every program carries its instructions, so any tier's answer can be checked
// against the general tier's.
enum class Tier : uint8_t {
    kGeneral = 1,  // thread-list simulation; runs every pattern tyran accepts
    kLiteral = 2,  // the pattern is plain bytes: the first tier_arg bytes of `literals`
    kClassRun = 3, // one byte of classes[0]; a greedy run of them when tier_arg == 1
    kSteps = 4,    // anchored at the start, consuming the whole subject: `steps`
    // Match-only tiers (is_match, never boundaries): `walk` holds the blob of a
    // walker shared with LIKE.
    kTable = 5,          // a byte-DFA transition table (table_walk.h)
    kLiteralProgram = 6, // literals joined by `.*` / `.+` gaps (literal_program.h)
};

inline bool match_only(Tier tier) {
    return tier == Tier::kTable || tier == Tier::kLiteralProgram;
}

// The step tier: a pattern that is a fixed sequence of these, anchored at the
// start and consuming the whole subject (Q28's `^https?://(?:www\.)?([^/]+)/.*$`).
// Optional literals are its only choice points.
enum class StepKind : uint8_t {
    kLiteral = 1,      // literals[offset, offset + length)
    kOptional = 2,     // the same, taken greedily: skipped if what follows fails
    kCaptureUntil = 3, // [^byte]+ into `group`; the next step is a literal starting with byte
    kRest = 4,         // the rest of the subject (always the last step)
};
inline constexpr uint8_t kRestMayBeEmpty = 1; // `*` rather than `+`
inline constexpr uint8_t kRestNoNewline = 2;  // `.` without (?s)
inline constexpr uint32_t kMaxSteps = 16;

struct Step {
    uint8_t kind;
    uint8_t flags; // kRest: kRestMayBeEmpty | kRestNoNewline
    uint8_t byte;  // kCaptureUntil
    uint8_t reserved;
    uint32_t group;
    uint32_t offset;
    uint32_t length;
};
static_assert(sizeof(Step) == 16, "Step is part of the blob format");

struct Program {
    Tier tier = Tier::kGeneral;
    uint32_t tier_arg = 0; // meaning depends on the tier (see Tier)
    // The first prefilter_len bytes of `literals` occur in every match. A subject
    // without them cannot match, whatever the tier.
    uint32_t prefilter_len = 0;
    bool prefilter_folded = false; // that text is lower case and occurs in either case
    bool anchored_start = false; // the pattern can only match at offset 0
    // Every match ends at the end of the subject: find walks back from there.
    bool from_end = false;
    bool long_tail = false; // from_end, and the walk back can cover the whole subject (`.*$`)
    bool has_template = false;
    uint32_t group_count = 0; // capture groups, not counting the whole match
    std::vector<Inst> insts;
    std::vector<ByteSet> classes;
    std::vector<Segment> segments;
    std::vector<Step> steps; // kSteps tier only
    std::string literals;
    std::string walk; // kTable / kLiteralProgram only: the walker's blob
};

std::string serialize(const Program& program);

// Decodes and validates a blob. A blob that fails validation is refused: the
// matcher never has to bounds-check a jump target or a class index.
bool decode(const uint8_t* blob, size_t size, Program& out, std::string& error);

} // namespace tyran
