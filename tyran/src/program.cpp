#include "tyran/program.h"

#include <cstring>

#include "tyran/literal_program.h"
#include "tyran/table_walk.h"

namespace tyran {

namespace {

constexpr uint32_t kMagic = 0x4E525954u; // "TYRN", little-endian
constexpr uint16_t kVersion = 5; // 2: tiers; 3: prefilter_len; 4: steps; 5: walk
constexpr uint8_t kFlagAnchoredStart = 1;
constexpr uint8_t kFlagHasTemplate = 2;
constexpr uint8_t kFlagFromEnd = 4;
constexpr uint8_t kFlagLongTail = 8;
constexpr uint8_t kFlagPrefilterFolded = 16;

struct Header {
    uint32_t magic;
    uint16_t version;
    uint8_t tier;
    uint8_t flags;
    uint32_t inst_count;
    uint32_t class_count;
    uint32_t group_count;
    uint32_t segment_count;
    uint32_t literal_bytes;
    uint32_t tier_arg;
    uint32_t prefilter_len;
    uint32_t step_count;
    uint32_t walk_bytes;
};
static_assert(sizeof(Header) == 44, "Header is part of the blob format");

template <typename T>
void append(std::string& out, const T* items, size_t count) {
    out.append(reinterpret_cast<const char*>(items), count * sizeof(T));
}

bool fail(std::string& error, const char* message) {
    error = std::string("tyran: malformed program: ") + message;
    return false;
}

} // namespace

std::string serialize(const Program& program) {
    Header header{};
    header.magic = kMagic;
    header.version = kVersion;
    header.tier = static_cast<uint8_t>(program.tier);
    header.flags = static_cast<uint8_t>((program.anchored_start ? kFlagAnchoredStart : 0) |
                                        (program.has_template ? kFlagHasTemplate : 0) |
                                        (program.from_end ? kFlagFromEnd : 0) |
                                        (program.long_tail ? kFlagLongTail : 0) |
                                        (program.prefilter_folded ? kFlagPrefilterFolded : 0));
    header.inst_count = static_cast<uint32_t>(program.insts.size());
    header.class_count = static_cast<uint32_t>(program.classes.size());
    header.group_count = program.group_count;
    header.segment_count = static_cast<uint32_t>(program.segments.size());
    header.literal_bytes = static_cast<uint32_t>(program.literals.size());
    header.tier_arg = program.tier_arg;
    header.prefilter_len = program.prefilter_len;
    header.step_count = static_cast<uint32_t>(program.steps.size());
    header.walk_bytes = static_cast<uint32_t>(program.walk.size());

    std::string out;
    append(out, &header, 1);
    append(out, program.insts.data(), program.insts.size());
    append(out, program.classes.data(), program.classes.size());
    append(out, program.segments.data(), program.segments.size());
    append(out, program.steps.data(), program.steps.size());
    out.append(program.literals);
    out.append(program.walk);
    return out;
}

bool decode(const uint8_t* blob, size_t size, Program& out, std::string& error) {
    Header header;
    if (size < sizeof(Header)) return fail(error, "too short");
    std::memcpy(&header, blob, sizeof(Header));
    if (header.magic != kMagic) return fail(error, "not a tyran program");
    if (header.version != kVersion) return fail(error, "unsupported version");
    switch (static_cast<Tier>(header.tier)) {
    case Tier::kGeneral:
        if (header.tier_arg != 0) return fail(error, "tier argument out of range");
        break;
    case Tier::kLiteral:
        if (header.tier_arg == 0 || header.tier_arg > header.literal_bytes)
            return fail(error, "tier argument out of range");
        break;
    case Tier::kClassRun:
        if (header.tier_arg > 1 || header.class_count == 0)
            return fail(error, "tier argument out of range");
        break;
    case Tier::kSteps:
        if (header.tier_arg != 0 || header.step_count == 0)
            return fail(error, "tier argument out of range");
        break;
    case Tier::kTable:
    case Tier::kLiteralProgram:
        if (header.tier_arg != 0 || header.walk_bytes == 0 ||
            (header.flags & kFlagHasTemplate) != 0)
            return fail(error, "tier argument out of range");
        break;
    default:
        return fail(error, "unknown tier");
    }
    if (header.step_count > kMaxSteps) return fail(error, "too many steps");
    if (!match_only(static_cast<Tier>(header.tier)) && header.walk_bytes != 0)
        return fail(error, "walk blob on a tier without one");
    if (header.prefilter_len > header.literal_bytes)
        return fail(error, "prefilter out of range");
    if (header.inst_count == 0 || header.inst_count > kMaxInsts)
        return fail(error, "instruction count out of range");

    const uint64_t slots = 2 * (uint64_t{header.group_count} + 1);
    if (uint64_t{header.inst_count} * slots > kMaxThreadSlots)
        return fail(error, "too many capture slots");

    const uint64_t expected = sizeof(Header) + uint64_t{header.inst_count} * sizeof(Inst) +
                              uint64_t{header.class_count} * sizeof(ByteSet) +
                              uint64_t{header.segment_count} * sizeof(Segment) +
                              uint64_t{header.step_count} * sizeof(Step) + header.literal_bytes +
                              header.walk_bytes;
    if (expected != size) return fail(error, "size does not match header");

    Program program;
    program.tier = static_cast<Tier>(header.tier);
    program.tier_arg = header.tier_arg;
    program.prefilter_len = header.prefilter_len;
    program.anchored_start = (header.flags & kFlagAnchoredStart) != 0;
    program.from_end = (header.flags & kFlagFromEnd) != 0;
    program.long_tail = (header.flags & kFlagLongTail) != 0;
    program.prefilter_folded = (header.flags & kFlagPrefilterFolded) != 0;
    program.has_template = (header.flags & kFlagHasTemplate) != 0;
    program.group_count = header.group_count;

    const uint8_t* cursor = blob + sizeof(Header);
    program.insts.resize(header.inst_count);
    std::memcpy(program.insts.data(), cursor, header.inst_count * sizeof(Inst));
    cursor += header.inst_count * sizeof(Inst);
    program.classes.resize(header.class_count);
    if (header.class_count != 0)
        std::memcpy(program.classes.data(), cursor, header.class_count * sizeof(ByteSet));
    cursor += header.class_count * sizeof(ByteSet);
    program.segments.resize(header.segment_count);
    if (header.segment_count != 0)
        std::memcpy(program.segments.data(), cursor, header.segment_count * sizeof(Segment));
    cursor += header.segment_count * sizeof(Segment);
    program.steps.resize(header.step_count);
    if (header.step_count != 0)
        std::memcpy(program.steps.data(), cursor, header.step_count * sizeof(Step));
    cursor += header.step_count * sizeof(Step);
    program.literals.assign(reinterpret_cast<const char*>(cursor), header.literal_bytes);
    cursor += header.literal_bytes;
    program.walk.assign(reinterpret_cast<const char*>(cursor), header.walk_bytes);
    const auto* walk = reinterpret_cast<const uint8_t*>(program.walk.data());
    if (program.tier == Tier::kTable) {
        table::DfaProgram table;
        if (!table::decode(walk, program.walk.size(), &table))
            return fail(error, "malformed table");
        // table::decode checks only the layout (kernels call it per morsel); the
        // walker indexes by these, so this boundary checks them once.
        for (size_t i = 0; i < size_t{table.num_states} * 256; ++i) {
            uint16_t entry;
            std::memcpy(&entry, table.table + i, sizeof entry);
            if (entry != table::kDead && (entry & table::kStateMask) >= table.num_states)
                return fail(error, "table transition out of range");
        }
        const bool seeks = table.lit_len != 0 && !table.reversed;
        for (size_t s = 0; s < table.num_states; ++s)
            if (table.accel[s * 4] > 3 && !(seeks && table.accel[s * 4] == table::kFindLiteral))
                return fail(error, "table escape count out of range");
    } else if (program.tier == Tier::kLiteralProgram) {
        literal_program::LikeProgram literal;
        if (!literal_program::decode(walk, program.walk.size(), &literal))
            return fail(error, "malformed literal program");
    }

    const uint32_t count = header.inst_count;
    for (const Inst& inst : program.insts) {
        switch (static_cast<Op>(inst.op)) {
        case Op::kByte:
            if (inst.x >= count) return fail(error, "jump target out of range");
            break;
        case Op::kClass:
            if (inst.x >= count) return fail(error, "jump target out of range");
            if (inst.y >= header.class_count) return fail(error, "class index out of range");
            break;
        case Op::kSplit:
            if (inst.x >= count || inst.y >= count)
                return fail(error, "jump target out of range");
            break;
        case Op::kJump:
            if (inst.x >= count) return fail(error, "jump target out of range");
            break;
        case Op::kSave:
            if (inst.x >= count) return fail(error, "jump target out of range");
            if (inst.y >= slots) return fail(error, "capture slot out of range");
            break;
        case Op::kAssert:
            if (inst.x >= count) return fail(error, "jump target out of range");
            if (inst.arg < static_cast<uint8_t>(Assert::kBeginText) ||
                inst.arg > static_cast<uint8_t>(Assert::kNotWordBoundary))
                return fail(error, "unknown assertion");
            break;
        case Op::kFail:
        case Op::kMatch:
            break;
        default:
            return fail(error, "unknown instruction");
        }
    }

    if (!program.has_template && header.segment_count != 0)
        return fail(error, "segments without a template");
    for (const Segment& segment : program.segments) {
        if (segment.group == kLiteralSegment) {
            if (uint64_t{segment.offset} + segment.length > header.literal_bytes)
                return fail(error, "template literal out of range");
        } else if (segment.group > header.group_count) {
            return fail(error, "template group out of range");
        }
    }

    // The step executor trusts these: every literal in range, every capture
    // followed by a literal that starts with its stop byte, kRest last.
    for (size_t i = 0; i < program.steps.size(); ++i) {
        const Step& step = program.steps[i];
        switch (static_cast<StepKind>(step.kind)) {
        case StepKind::kLiteral:
        case StepKind::kOptional:
            if (step.length == 0 || uint64_t{step.offset} + step.length > header.literal_bytes)
                return fail(error, "step literal out of range");
            break;
        case StepKind::kCaptureUntil: {
            if (step.group == 0 || step.group > header.group_count)
                return fail(error, "step group out of range");
            if (i + 1 >= program.steps.size()) return fail(error, "capture step not followed");
            const Step& next = program.steps[i + 1];
            if (static_cast<StepKind>(next.kind) != StepKind::kLiteral ||
                static_cast<uint8_t>(program.literals[next.offset]) != step.byte)
                return fail(error, "capture step not followed by its stop byte");
            break;
        }
        case StepKind::kRest:
            if (i + 1 != program.steps.size()) return fail(error, "rest step not last");
            if ((step.flags & ~(kRestMayBeEmpty | kRestNoNewline)) != 0)
                return fail(error, "unknown rest flags");
            break;
        default:
            return fail(error, "unknown step");
        }
    }

    // ...and that a match sets every group: each is captured by exactly one step.
    if (program.tier == Tier::kSteps) {
        uint32_t captured = 0;
        uint32_t seen = 0;
        for (const Step& step : program.steps)
            if (static_cast<StepKind>(step.kind) == StepKind::kCaptureUntil) {
                ++captured;
                seen |= 1u << step.group;
            }
        if (captured != header.group_count || seen != ((2u << header.group_count) - 2u))
            return fail(error, "step groups do not cover the program's groups");
    }

    out = std::move(program);
    return true;
}

} // namespace tyran
