// A grammar-driven `main()` for the tyran harnesses: generates inputs, runs
// them, and keeps any that fail.
//
// libFuzzer's runtime is not on the macOS dev machine (see replay_main.cpp), and
// byte-mutating a regex rarely yields one that parses. This writes patterns from
// a grammar of the syntax tyran accepts — with some it refuses, and some raw
// bytes — and subjects built from the pattern's own bytes, so matches happen.
// Built against fuzz_tyran.cpp it fuzzes answers against RE2; built with
// -DTYRAN_GEN_BLOB against fuzz_tyran_blob.cpp it compiles a pattern, mutates the
// program blob, and runs that.
//
//   tyran_gen <seed> <seconds> <crash-dir> [--runs N | --emit N]
//
// A failing input (disagreement, sanitizer report, crash, or an input that runs
// past the alarm) is written to <crash-dir>/crash-<seed>-<n> before the process
// dies, so `make replay` re-runs it. --runs runs N inputs, however long they take,
// instead of stopping after <seconds>. --emit writes N generated inputs to
// <crash-dir> instead of running them: corpus seeds for libFuzzer.

#include <algorithm>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fcntl.h>
#include <random>
#include <string>
#include <string_view>
#include <unistd.h>
#include <vector>

#ifdef TYRAN_GEN_BLOB
#include "tyran/compile.h"
#endif

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size);
extern "C" void __sanitizer_set_death_callback(void (*callback)(void));

namespace {

std::mt19937_64 rng;
size_t pick(size_t n) { return std::uniform_int_distribution<size_t>(0, n - 1)(rng); }
bool chance(double p) { return std::uniform_real_distribution<double>(0, 1)(rng) < p; }

// ── crash capture ────────────────────────────────────────────────────────────

std::string current;  // the input being run
char crash_path[4096];

void save() {
    int fd = open(crash_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd >= 0) {
        ssize_t ignored = write(fd, current.data(), current.size());
        (void)ignored;
        close(fd);
    }
}

void dump() {
    save();
    const char note[] = "\ntyran_gen: failing input written to ";
    ssize_t ignored = write(2, note, sizeof note - 1);
    ignored = write(2, crash_path, strlen(crash_path));
    ignored = write(2, "\n", 1);
    (void)ignored;
}

void on_signal(int sig) {
    if (sig == SIGALRM) {
        const char note[] = "\ntyran_gen: input ran past the alarm (a hang, or worse than linear)\n";
        ssize_t ignored = write(2, note, sizeof note - 1);
        (void)ignored;
    }
    dump();
    signal(sig, SIG_DFL);
    raise(sig == SIGALRM ? SIGABRT : sig);
}

// ── patterns ─────────────────────────────────────────────────────────────────

const char kLiterals[] = "aaabbcAB01 -_/.\n";

std::string literal() {
    char c = kLiterals[pick(sizeof kLiterals - 1)];
    if (c == '.') return "\\.";
    if (c == '\n') return chance(0.5) ? "\\n" : "\n";
    if (chance(0.03)) return "\xe9";     // non-ASCII outside a class: accepted, matched as one byte
    if (chance(0.02)) return "\\x61";
    return std::string(1, c);
}

std::string class_item() {
    switch (pick(9)) {
    case 0: return "a-c";
    case 1: return "0-9";
    case 2: return "[:digit:]";
    case 3: return "[:alpha:]";
    case 4: return "\\d";
    case 5: return "\\s";
    case 6: return "\\w";
    case 7: return "\\n";
    default: {
        char c = "abcAB01 -_/."[pick(12)];
        return c == '-' ? "\\-" : std::string(1, c);
    }
    }
}

std::string atom(int depth);

std::string regex(int depth) {
    std::string out;
    int alternatives = depth < 3 && chance(0.2) ? 2 + pick(2) : 1;
    for (int a = 0; a < alternatives; ++a) {
        if (a) out += '|';
        if (chance(0.05)) continue; // an empty alternative
        int pieces = 1 + pick(depth == 0 ? 5 : 3);
        for (int p = 0; p < pieces; ++p) {
            std::string piece = atom(depth);
            if (chance(0.35)) {
                switch (pick(7)) {
                case 0: piece += '*'; break;
                case 1: piece += '+'; break;
                case 2: piece += '?'; break;
                case 3: piece += "{" + std::to_string(pick(4)) + "}"; break;
                case 4: piece += "{" + std::to_string(pick(3)) + ",}"; break;
                case 5: {
                    size_t lo = pick(3);
                    piece += "{" + std::to_string(lo) + "," + std::to_string(lo + pick(4)) + "}";
                    break;
                }
                default: // wide counted repeats: many instructions, past BitState and the DFA budget
                    piece += "{" + std::to_string(pick(3)) + "," + std::to_string(4 + pick(14)) + "}";
                }
                if (chance(0.3)) piece += '?';
            }
            out += piece;
        }
    }
    return out;
}

std::string atom(int depth) {
    size_t kind = pick(depth < 3 ? 20 : 14);
    switch (kind) {
    case 0: case 1: case 2: case 3: case 4: case 5: return literal();
    case 6: return ".";
    case 7: {
        std::string c = chance(0.3) ? "[^" : "[";
        for (size_t i = 1 + pick(3); i > 0; --i) c += class_item();
        return c + "]";
    }
    case 8: {
        const char* e[] = {"\\d", "\\w", "\\s", "\\D", "\\W", "\\S"};
        return e[pick(6)];
    }
    case 9: {
        const char* a[] = {"^", "$", "\\A", "\\z", "\\b", "\\B"};
        return a[pick(6)];
    }
    case 10: case 11: case 12: case 13: return literal() + literal();
    case 14: case 15: return "(" + regex(depth + 1) + ")";
    case 16: return "(?:" + regex(depth + 1) + ")";
    case 17: return "(?P<g" + std::to_string(pick(100)) + ">" + regex(depth + 1) + ")";
    case 18: {
        const char* f[] = {"i", "s", "m", "U", "-i", "i-s", "is"};
        return "(?" + std::string(f[pick(7)]) + ":" + regex(depth + 1) + ")";
    }
    default: {
        const char* f[] = {"(?i)", "(?s)", "(?m)", "(?U)", "(?-i)"};
        return f[pick(5)];
    }
    }
}

std::string pattern() {
    if (chance(0.02)) { // raw bytes: the refusal path must not crash either
        std::string s;
        for (size_t i = pick(20); i > 0; --i) s += static_cast<char>(pick(256));
        return s;
    }
    if (chance(0.03)) { // constructs tyran refuses
        const char* r[] = {"\\p{L}", "[\xe9]", "(?i)\xe9", "a++", "(?=a)", "\\1", "[[:word:]]"};
        return regex(1) + r[pick(7)];
    }
    std::string p = regex(0);
    return p.size() > 255 ? p.substr(0, 255) : p;
}

std::string template_for(const std::string& pat) {
    size_t groups = 0;
    for (size_t i = 0; i < pat.size(); ++i) {
        if (pat[i] == '\\') { ++i; continue; }
        if (pat[i] == '(' && (i + 1 >= pat.size() || pat[i + 1] != '?' || (i + 2 < pat.size() && pat[i + 2] == 'P'))) ++groups;
    }
    std::string t;
    for (size_t i = pick(5); i > 0; --i) {
        switch (pick(5)) {
        case 0: t += "\\" + std::to_string(pick(groups + 1)); break;
        case 1: t += "\\\\"; break;
        case 2: if (chance(0.1)) t += "\\" + std::to_string(pick(10)); break; // maybe past the last group
        default: t += "xy<>"[pick(4)];
        }
    }
    return t;
}

// ── subjects ─────────────────────────────────────────────────────────────────

std::string subject(const std::string& pat) {
    // Bytes of the pattern itself (its literals), a common alphabet, and the odd
    // raw byte; mostly short, sometimes long enough to leave BitState's bitmap.
    std::string pool = "aabbcAB01 -_/.\n\n" + pat;
    size_t length = chance(0.06) ? 300 + pick(6000) : pick(28);
    std::string s;
    for (size_t i = 0; i < length; ++i) {
        if (chance(0.02)) s += static_cast<char>(pick(256));
        else if (chance(0.01)) s += '\0';
        else s += pool[pick(pool.size())];
    }
    return s;
}

void put16(std::string& out, const std::string& s) {
    size_t n = std::min<size_t>(s.size(), 0xffff);
    out += static_cast<char>(n & 0xff);
    out += static_cast<char>(n >> 8);
    out.append(s, 0, n);
}

std::string make_input() {
    std::string pat = pattern();
    std::vector<std::string> subjects;
    for (size_t i = 1 + pick(10); i > 0; --i) subjects.push_back(subject(pat));
    std::string out;
#ifdef TYRAN_GEN_BLOB
    std::string blob, error;
    std::string templ = template_for(pat);
    std::string_view tv = templ;
    bool ok = chance(0.3) ? tyran::compile(pat, &tv, blob, error)
            : chance(0.5) ? tyran::compile(pat, nullptr, blob, error)
                          : tyran::compile_for_match(pat, blob, error);
    if (!ok) {
        for (size_t i = pick(60); i > 0; --i) blob += static_cast<char>(pick(256)); // garbage
    }
    for (size_t m = 1 + pick(4); m > 0 && !blob.empty(); --m) {
        size_t at = pick(blob.size());
        switch (pick(6)) {
        case 0: blob[at] ^= static_cast<char>(1u << pick(8)); break;
        case 1: blob[at] = static_cast<char>(pick(256)); break;
        case 2: blob[at] = static_cast<char>(chance(0.5) ? 0xff : 0x00); break;
        case 3: blob.resize(at); break;
        case 4: blob.insert(at, 1, static_cast<char>(pick(256))); break;
        default: { // a little-endian word set to a boundary value
            uint32_t v[] = {0, 1, 0x7fffffffu, 0xffffffffu, 0x10000u, 255};
            uint32_t w = v[pick(6)];
            for (int b = 0; b < 4 && at + b < blob.size(); ++b) blob[at + b] = static_cast<char>(w >> (8 * b));
        }
        }
    }
    put16(out, blob);
#else
    bool has_template = chance(0.4);
    std::string templ = has_template ? template_for(pat) : "";
    out += static_cast<char>(has_template ? 1 : 0);
    out += static_cast<char>(pat.size());
    out += pat;
    out += static_cast<char>(std::min<size_t>(templ.size(), 255));
    out.append(templ, 0, 255);
#endif
    for (const auto& s : subjects) put16(out, s);
    return out;
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 4) {
        std::fprintf(stderr, "usage: %s <seed> <seconds> <crash-dir> [--runs N | --emit N]\n", argv[0]);
        return 2;
    }
    const uint64_t seed = std::strtoull(argv[1], nullptr, 10);
    const double seconds = std::atof(argv[2]);
    const char* dir = argv[3];
    rng.seed(seed);

    if (argc == 6 && std::strcmp(argv[4], "--emit") == 0) {
        for (long i = 0, n = std::atol(argv[5]); i < n; ++i) {
            std::string in = make_input();
            std::snprintf(crash_path, sizeof crash_path, "%s/seed-%llu-%ld", dir, (unsigned long long)seed, i);
            current = in;
            save();
        }
        return 0;
    }

    const unsigned long long limit =
        argc == 6 && std::strcmp(argv[4], "--runs") == 0 ? std::strtoull(argv[5], nullptr, 10) : 0;
    __sanitizer_set_death_callback(dump);
    signal(SIGABRT, on_signal);
    signal(SIGSEGV, on_signal);
    signal(SIGBUS, on_signal);
    signal(SIGALRM, on_signal);

    const time_t end = time(nullptr) + static_cast<time_t>(seconds);
    unsigned long long runs = 0;
    while (limit ? runs < limit : time(nullptr) < end) {
        current = make_input();
        std::snprintf(crash_path, sizeof crash_path, "%s/crash-%llu-%llu", dir, (unsigned long long)seed, runs);
        alarm(60);
        LLVMFuzzerTestOneInput(reinterpret_cast<const uint8_t*>(current.data()), current.size());
        ++runs;
    }
    alarm(0);
    std::printf("seed %llu: %llu inputs, no failure\n", (unsigned long long)seed, runs);
    return 0;
}
