// tyran vs RE2 on identical bytes, from native code.
//
//     make -C dev/tyran_bench run            (subjects: dev/tyran_bench/dump_subjects.py)
//
// Every workload is one operation (match | count | replace | extract) of one
// pattern over one subject file. Each is first VERIFIED row by row against RE2
// (a disagreement stops the run: a timing of a wrong answer is worthless), then
// timed in three arms, interleaved with the arm order rotated each round:
//
//   re2     one RE2 object, built once, reused for every row (its best case).
//   reused  one tyran context, built once, run over the rows batch by batch.
//   cold    a fresh tyran context per batch: what the draken kernels do today
//           (decode the blob and build the Matcher on every call, so the lazy
//           DFAs start empty every morsel).
//
// A "context" is exactly what draken_rlike / draken__tyran_* build per call, and
// a batch runs the kernels' own row loop (the 8-lane table walk for the table
// tier, the slicing path for single-group step replaces), so cold - reused is
// the per-morsel setup cost and reused / re2 is the steady-state gap.
//
// Reported separately: compile (tyran::compile vs RE2 construction) and setup
// (one context build). RE2's count is the GlobalReplace loop with no output,
// which is the loop tyran's sweep copies; its replace is GlobalReplace on a copy
// of the row, as an RE2 caller must make one.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "re2/re2.h"
#include "tyran/compile.h"
#include "tyran/literal_program.h"
#include "tyran/matcher.h"
#include "tyran/program.h"
#include "tyran/table_walk.h"

namespace {

using Clock = std::chrono::steady_clock;

[[noreturn]] void die(const std::string& message) {
    std::fprintf(stderr, "tyran_vs_re2: %s\n", message.c_str());
    std::exit(1);
}

double ns_since(Clock::time_point t0) {
    return std::chrono::duration<double, std::nano>(Clock::now() - t0).count();
}

double median(std::vector<double> v) {
    std::sort(v.begin(), v.end());
    const size_t n = v.size();
    return n % 2 ? v[n / 2] : (v[n / 2 - 1] + v[n / 2]) / 2;
}

// ── subjects ─────────────────────────────────────────────────────────────────

struct Subjects {
    std::string bytes;
    std::vector<size_t> offsets{0}; // row i is bytes[offsets[i], offsets[i+1])
    uint32_t rows() const { return static_cast<uint32_t>(offsets.size() - 1); }
    const uint8_t* data(uint32_t i) const {
        return reinterpret_cast<const uint8_t*>(bytes.data()) + offsets[i];
    }
    uint32_t length(uint32_t i) const { return static_cast<uint32_t>(offsets[i + 1] - offsets[i]); }
    void add(std::string_view row) {
        bytes.append(row);
        offsets.push_back(bytes.size());
    }
};

std::string read_file(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) die("cannot open " + path);
    std::ostringstream s;
    s << in.rdbuf();
    return s.str();
}

// dump_subjects.py's format: u32 rows, then u32 length + bytes per row.
Subjects load_subjects(const std::string& path) {
    const std::string raw = read_file(path);
    size_t at = 0;
    auto u32 = [&]() {
        if (at + 4 > raw.size()) die(path + ": truncated");
        uint32_t v;
        std::memcpy(&v, raw.data() + at, 4);
        at += 4;
        return v;
    };
    Subjects s;
    const uint32_t n = u32();
    s.bytes.reserve(raw.size());
    s.offsets.reserve(n + 1);
    for (uint32_t i = 0; i < n; ++i) {
        const uint32_t len = u32();
        if (at + len > raw.size()) die(path + ": truncated");
        s.add(std::string_view(raw.data() + at, len));
        at += len;
    }
    return s;
}

// tests/fuzzing/native/fuzz_tyran.cpp's input format: flags byte (bit 0: has a
// template), u8 length + pattern, u8 length + template, then u16 length + bytes
// per subject.
void load_fuzz_case(const std::string& path, std::string& pattern, std::optional<std::string>& templ,
                    Subjects& s) {
    const std::string raw = read_file(path);
    size_t at = 0;
    auto take8 = [&](std::string& out) {
        if (at >= raw.size()) die(path + ": truncated");
        const size_t n = static_cast<uint8_t>(raw[at++]);
        if (at + n > raw.size()) die(path + ": truncated");
        out.assign(raw, at, n);
        at += n;
    };
    if (raw.empty()) die(path + ": empty");
    const bool has_template = raw[at++] & 1;
    std::string t;
    take8(pattern);
    take8(t);
    if (has_template) templ = t;
    while (at + 2 <= raw.size() && s.rows() < 64) { // the fuzzer reads at most 64
        size_t n = static_cast<uint8_t>(raw[at]) | (size_t(static_cast<uint8_t>(raw[at + 1])) << 8);
        at += 2;
        n = std::min(n, raw.size() - at);
        s.add(std::string_view(raw.data() + at, n));
        at += n;
    }
}

// ── workloads ────────────────────────────────────────────────────────────────

enum class Op { kMatch, kCount, kReplace, kExtract };

struct Workload {
    std::string name;
    Op op;
    std::string subjects; // a subject file stem in --data, or fuzz:<path>
    std::string pattern;
    std::optional<std::string> templ; // replace
    uint32_t group = 0;               // extract
};

std::vector<std::string> split_tabs(const std::string& line) {
    std::vector<std::string> out;
    size_t from = 0;
    for (;;) {
        const size_t tab = line.find('\t', from);
        out.push_back(line.substr(from, tab - from));
        if (tab == std::string::npos) return out;
        from = tab + 1;
    }
}

// name<TAB>op<TAB>subjects<TAB>pattern[<TAB>template | group]; '#' starts a comment.
std::vector<Workload> load_workloads(const std::string& path) {
    std::vector<Workload> out;
    std::istringstream in(read_file(path));
    std::string line;
    int lineno = 0;
    while (std::getline(in, line)) {
        ++lineno;
        if (line.empty() || line[0] == '#') continue;
        const auto f = split_tabs(line);
        const std::string where = path + ":" + std::to_string(lineno);
        if (f.size() < 4) die(where + ": expected name, op, subjects, pattern");
        Workload w{f[0], Op::kMatch, f[2], f[3]};
        if (f[1] == "match") w.op = Op::kMatch;
        else if (f[1] == "count") w.op = Op::kCount;
        else if (f[1] == "replace") w.op = Op::kReplace;
        else if (f[1] == "extract") w.op = Op::kExtract;
        else die(where + ": unknown op " + f[1]);
        if (w.op == Op::kReplace) {
            if (f.size() != 5 && w.subjects.rfind("fuzz:", 0) != 0) die(where + ": replace needs a template");
            if (f.size() == 5) w.templ = f[4];
        } else if (w.op == Op::kExtract) {
            if (f.size() != 5) die(where + ": extract needs a group");
            w.group = static_cast<uint32_t>(std::stoul(f[4]));
        } else if (f.size() != 4) {
            die(where + ": too many fields");
        }
        out.push_back(std::move(w));
    }
    return out;
}

const char* tier_name(tyran::Tier t) {
    switch (t) {
    case tyran::Tier::kGeneral: return "general";
    case tyran::Tier::kLiteral: return "literal";
    case tyran::Tier::kClassRun: return "class-run";
    case tyran::Tier::kSteps: return "steps";
    case tyran::Tier::kTable: return "table";
    case tyran::Tier::kLiteralProgram: return "literal-prog";
    }
    return "?";
}

const char* op_name(Op op) {
    switch (op) {
    case Op::kMatch: return "match";
    case Op::kCount: return "count";
    case Op::kReplace: return "replace";
    case Op::kExtract: return "extract";
    }
    return "?";
}

// ── tyran: what one kernel call builds, and its row loop ─────────────────────

struct TyranContext {
    tyran::Program program;
    tyran::table::DfaProgram dfa{};
    tyran::literal_program::LikeProgram literal_prog{};
    const tyran::literal_program::LikeProgram* literal = nullptr;
    bool table = false;
    std::optional<tyran::Matcher> matcher; // borrows `program`: the context never moves
    bool slice_group = false;              // draken__tyran_replace's replace_by_slicing
    std::string replaced;                  // the replace kernel's per-call output buffer

    TyranContext(const std::string& blob, Op op) {
        std::string error;
        if (!tyran::decode(reinterpret_cast<const uint8_t*>(blob.data()), blob.size(), program, error))
            die("blob does not decode: " + error);
        const auto* walk = reinterpret_cast<const uint8_t*>(program.walk.data());
        if (op == Op::kMatch && program.tier == tyran::Tier::kTable) {
            if (!tyran::table::decode(walk, program.walk.size(), &dfa)) die("table does not decode");
            table = true;
        } else if (op == Op::kMatch && program.tier == tyran::Tier::kLiteralProgram) {
            if (!tyran::literal_program::decode(walk, program.walk.size(), &literal_prog))
                die("literal program does not decode");
            literal = &literal_prog;
        } else {
            matcher.emplace(program);
        }
        slice_group = op == Op::kReplace && program.tier == tyran::Tier::kSteps &&
                      program.segments.size() == 1 &&
                      program.segments[0].group != tyran::kLiteralSegment;
    }
    TyranContext(const TyranContext&) = delete;
    TyranContext& operator=(const TyranContext&) = delete;
};

// Runs rows [lo, hi) and returns a checksum the timing loop keeps alive.
uint64_t tyran_batch(TyranContext& c, const Workload& w, const Subjects& s, uint32_t lo, uint32_t hi) {
    uint64_t sum = 0;
    switch (w.op) {
    case Op::kMatch:
        if (c.table) {
            tyran::table::match_all(
                &c.dfa, hi - lo,
                [&](uint32_t i, const uint8_t** p, uint32_t* len) {
                    *p = s.data(lo + i);
                    *len = s.length(lo + i);
                    return true;
                },
                [&](uint32_t, int m) { sum += m != 0; });
        } else if (c.literal != nullptr) {
            for (uint32_t i = lo; i < hi; ++i)
                sum += tyran::literal_program::match(c.literal, s.data(i), s.length(i)) != 0;
        } else {
            for (uint32_t i = lo; i < hi; ++i) sum += c.matcher->is_match(s.data(i), s.length(i));
        }
        break;
    case Op::kCount:
        for (uint32_t i = lo; i < hi; ++i) sum += c.matcher->count(s.data(i), s.length(i));
        break;
    case Op::kReplace:
        if (c.slice_group) {
            const uint32_t g = c.program.segments[0].group;
            size_t caps[2 * (tyran::kMaxSteps + 1)];
            for (uint32_t i = lo; i < hi; ++i)
                sum += c.matcher->find(s.data(i), s.length(i), 0, caps, 2 * (g + 1))
                           ? caps[2 * g + 1] - caps[2 * g]
                           : s.length(i);
        } else {
            c.replaced.clear();
            for (uint32_t i = lo; i < hi; ++i)
                if (!c.matcher->replace_all(s.data(i), s.length(i), c.replaced)) sum += s.length(i);
            sum += c.replaced.size();
        }
        break;
    case Op::kExtract:
        for (uint32_t i = lo; i < hi; ++i) {
            size_t begin, size;
            if (c.matcher->extract(s.data(i), s.length(i), w.group, begin, size)) sum += 1 + size;
        }
        break;
    }
    return sum;
}

// ── RE2 ──────────────────────────────────────────────────────────────────────

std::unique_ptr<RE2> build_re2(const std::string& pattern) {
    RE2::Options options;
    options.set_encoding(RE2::Options::EncodingLatin1); // tyran matches bytes
    options.set_log_errors(false);
    auto re = std::make_unique<RE2>(pattern, options);
    if (!re->ok()) die("RE2 refuses " + pattern + ": " + re->error());
    return re;
}

// RE2::GlobalReplace's loop without the output.
size_t re2_count(const RE2& re, re2::StringPiece str) {
    re2::StringPiece m;
    const char* p = str.data();
    const char* ep = p + str.size();
    const char* lastend = nullptr;
    size_t count = 0;
    while (p <= ep) {
        if (!re.Match(str, static_cast<size_t>(p - str.data()), str.size(), RE2::UNANCHORED, &m, 1))
            break;
        if (m.data() == lastend && m.empty()) {
            ++p;
            continue;
        }
        p = m.data() + m.size();
        lastend = p;
        ++count;
    }
    return count;
}

re2::StringPiece piece(const Subjects& s, uint32_t i) {
    return re2::StringPiece(reinterpret_cast<const char*>(s.data(i)), s.length(i));
}

uint64_t re2_rows(const RE2& re, const Workload& w, const Subjects& s, uint32_t lo, uint32_t hi) {
    uint64_t sum = 0;
    std::vector<re2::StringPiece> sub(w.group + 1);
    std::string row;
    for (uint32_t i = lo; i < hi; ++i) {
        const re2::StringPiece str = piece(s, i);
        switch (w.op) {
        case Op::kMatch: sum += RE2::PartialMatch(str, re); break;
        case Op::kCount: sum += re2_count(re, str); break;
        case Op::kReplace:
            row.assign(str.data(), str.size());
            RE2::GlobalReplace(&row, re, *w.templ);
            sum += row.size();
            break;
        case Op::kExtract:
            if (re.Match(str, 0, str.size(), RE2::UNANCHORED, sub.data(), w.group + 1))
                sum += 1 + sub[w.group].size();
            break;
        }
    }
    return sum;
}

// ── verification: every row, every answer, before any timing ─────────────────

// Returns the rows the pattern matched (the hit rate printed per workload).
uint32_t verify(const Workload& w, const std::string& blob, const RE2& re, const Subjects& s) {
    TyranContext c(blob, w.op);
    uint32_t hits = 0;
    std::vector<re2::StringPiece> sub(w.group + 1);
    std::string got, want;
    auto fail = [&](uint32_t i, const std::string& what) {
        die(w.name + ": tyran disagrees with RE2 on row " + std::to_string(i) + " (" + what + ")");
    };
    for (uint32_t i = 0; i < s.rows(); ++i) {
        const re2::StringPiece str = piece(s, i);
        const bool re2_hit = RE2::PartialMatch(str, re);
        hits += re2_hit;
        switch (w.op) {
        case Op::kMatch:
            if ((tyran_batch(c, w, s, i, i + 1) != 0) != re2_hit) fail(i, "match");
            break;
        case Op::kCount:
            if (c.matcher->count(s.data(i), s.length(i)) != re2_count(re, str)) fail(i, "count");
            break;
        case Op::kReplace:
            got.clear();
            if (!c.matcher->replace_all(s.data(i), s.length(i), got)) got.assign(str.data(), str.size());
            want.assign(str.data(), str.size());
            RE2::GlobalReplace(&want, re, *w.templ);
            if (got != want) fail(i, "replace");
            if (c.slice_group) { // the kernel's slicing path must give the same bytes
                const uint32_t g = c.program.segments[0].group;
                size_t caps[2 * (tyran::kMaxSteps + 1)];
                const std::string sliced =
                    c.matcher->find(s.data(i), s.length(i), 0, caps, 2 * (g + 1))
                        ? std::string(str.data() + caps[2 * g], caps[2 * g + 1] - caps[2 * g])
                        : std::string(str.data(), str.size());
                if (sliced != want) fail(i, "replace by slicing");
            }
            break;
        case Op::kExtract: {
            size_t begin, size;
            const bool t = c.matcher->extract(s.data(i), s.length(i), w.group, begin, size);
            const bool r = re.Match(str, 0, str.size(), RE2::UNANCHORED, sub.data(), w.group + 1);
            if (t != r) fail(i, "extract found");
            if (t) {
                const bool r_set = sub[w.group].data() != nullptr;
                if ((begin != tyran::kNoPosition) != r_set) fail(i, "extract group set");
                if (r_set && (begin != size_t(sub[w.group].data() - str.data()) || size != sub[w.group].size()))
                    fail(i, "extract span");
            }
            break;
        }
        }
    }
    return hits;
}

// ── main ─────────────────────────────────────────────────────────────────────

struct Args {
    std::string workloads = "dev/tyran_bench/workloads.tsv";
    std::string data = "scratch/tyran_bench";
    std::string filter;
    std::string csv;
    int rounds = 7;
    uint32_t batch = 65536;
};

Args parse_args(int argc, char** argv) {
    Args a;
    for (int i = 1; i < argc; ++i) {
        const std::string k = argv[i];
        if (i + 1 >= argc) die("missing value for " + k);
        const std::string v = argv[++i];
        if (k == "--workloads") a.workloads = v;
        else if (k == "--data") a.data = v;
        else if (k == "--filter") a.filter = v;
        else if (k == "--csv") a.csv = v;
        else if (k == "--rounds") a.rounds = std::stoi(v);
        else if (k == "--batch") a.batch = static_cast<uint32_t>(std::stoul(v));
        else die("unknown option " + k);
    }
    if (a.rounds < 1 || a.batch < 1) die("--rounds and --batch must be positive");
    return a;
}

} // namespace

int main(int argc, char** argv) {
    const Args args = parse_args(argc, argv);
    std::vector<Workload> workloads = load_workloads(args.workloads);

    FILE* csv = nullptr;
    if (!args.csv.empty()) {
        csv = std::fopen(args.csv.c_str(), "w");
        if (csv == nullptr) die("cannot write " + args.csv);
        std::fprintf(csv, "workload,op,tier,subjects,rows,bytes,hit_rate,tyran_compile_us,re2_compile_us,"
                          "tyran_setup_us,re2_ns_row,reused_ns_row,cold_ns_row,reused_vs_re2,cold_vs_re2\n");
    }
    std::printf("batch %u rows, %d rounds, median per arm\n\n", args.batch, args.rounds);
    std::printf("%-22s %-7s %-12s %-6s %8s %6s %9s %9s %8s %10s %10s %10s %8s %8s\n", "workload", "op", "tier",
                "rows", "MiB", "hit%", "t.cmp µs", "r2.cmp µs", "setup µs", "re2 ns/r", "reused", "cold",
                "reu/re2", "cold/re2");

    for (Workload& w : workloads) {
        if (!args.filter.empty() && w.name.find(args.filter) == std::string::npos) continue;

        Subjects s;
        if (w.subjects.rfind("fuzz:", 0) == 0) {
            std::string pattern;
            load_fuzz_case(w.subjects.substr(5), pattern, w.templ, s);
            w.pattern = pattern;
            if (w.op == Op::kReplace && !w.templ) die(w.name + ": the fuzz case carries no template");
        } else {
            s = load_subjects(args.data + "/" + w.subjects + ".bin");
        }
        size_t bytes = s.bytes.size();

        // compile, both engines
        std::string blob, error;
        const std::string_view templ_view = w.templ ? std::string_view(*w.templ) : std::string_view();
        auto tyran_compile = [&]() {
            blob.clear();
            const bool ok = w.op == Op::kMatch ? tyran::compile_for_match(w.pattern, blob, error)
                                               : tyran::compile(w.pattern, w.templ ? &templ_view : nullptr,
                                                                blob, error);
            if (!ok) die(w.name + ": tyran refuses the pattern: " + error);
        };
        std::vector<double> t_cmp, r_cmp, setup;
        std::unique_ptr<RE2> re;
        for (int i = 0; i < 20; ++i) {
            auto t0 = Clock::now();
            tyran_compile();
            t_cmp.push_back(ns_since(t0));
            t0 = Clock::now();
            re = build_re2(w.pattern);
            r_cmp.push_back(ns_since(t0));
        }
        for (int i = 0; i < 200; ++i) {
            auto t0 = Clock::now();
            TyranContext c(blob, w.op);
            setup.push_back(ns_since(t0));
        }

        const uint32_t hits = verify(w, blob, *re, s);
        const uint32_t n = s.rows();

        // timing, arm order rotated each round
        std::vector<double> arm[3];
        uint64_t sink = 0;
        TyranContext reused(blob, w.op);
        for (int round = 0; round < args.rounds; ++round) {
            for (int k = 0; k < 3; ++k) {
                const int a = (round + k) % 3;
                const auto t0 = Clock::now();
                for (uint32_t lo = 0; lo < n; lo += args.batch) {
                    const uint32_t hi = std::min(n, lo + args.batch);
                    if (a == 0) sink += re2_rows(*re, w, s, lo, hi);
                    else if (a == 1) sink += tyran_batch(reused, w, s, lo, hi);
                    else {
                        TyranContext cold(blob, w.op);
                        sink += tyran_batch(cold, w, s, lo, hi);
                    }
                }
                arm[a].push_back(ns_since(t0) / n);
            }
        }
        if (sink == 0x5eed) std::puts(""); // keeps the work observable

        const tyran::Program& program = reused.program;
        const double re2_ns = median(arm[0]), reu = median(arm[1]), cold = median(arm[2]);
        const double hit_rate = n ? 100.0 * hits / n : 0;
        std::printf("%-22s %-7s %-12s %-6u %8.1f %6.1f %9.1f %9.1f %8.2f %10.1f %10.1f %10.1f %8.2f %8.2f\n",
                    w.name.c_str(), op_name(w.op), tier_name(program.tier), n, bytes / 1048576.0, hit_rate,
                    median(t_cmp) / 1e3, median(r_cmp) / 1e3, median(setup) / 1e3, re2_ns, reu, cold,
                    reu / re2_ns, cold / re2_ns);
        std::fflush(stdout);
        if (csv)
            std::fprintf(csv, "%s,%s,%s,%s,%u,%zu,%.2f,%.2f,%.2f,%.3f,%.2f,%.2f,%.2f,%.4f,%.4f\n", w.name.c_str(),
                         op_name(w.op), tier_name(program.tier), w.subjects.c_str(), n, bytes, hit_rate,
                         median(t_cmp) / 1e3, median(r_cmp) / 1e3, median(setup) / 1e3, re2_ns, reu, cold,
                         reu / re2_ns, cold / re2_ns);
    }
    if (csv) std::fclose(csv);
    return 0;
}
