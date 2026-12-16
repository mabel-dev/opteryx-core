#include "qwen3_tokenizer.hpp"

#include "qwen3_tokenizer_tables.h"
#include "yyjson.h"

#include <algorithm>
#include <cstring>
#include <fstream>
#include <limits>
#include <memory>
#include <sstream>
#include <stdexcept>

namespace qwen3 {

namespace {

// The reference pre-tokeniser's pattern. The scanner in split_pieces() implements exactly this;
// a tokenizer.json with any other pattern is refused rather than tokenised differently.
constexpr std::string_view kPattern =
    "(?i:'s|'t|'re|'ve|'m|'ll|'d)|[^\\r\\n\\p{L}\\p{N}]?\\p{L}+|\\p{N}| ?[^\\s\\p{L}\\p{N}]+[\\r\\n]*|"
    "\\s*[\\r\\n]+|\\s+(?!\\S)|\\s+";

constexpr uint32_t kInvalid = 0xFFFFFFFFu;  // a byte that is not valid UTF-8

// ---------------------------------------------------------------------------------------------
// Character classes
// ---------------------------------------------------------------------------------------------

template <std::size_t N>
bool in_ranges(const qwen3_tables::CodeRange (&table)[N], uint32_t cp) {
    std::size_t lo = 0, hi = N;
    while (lo < hi) {
        const std::size_t mid = (lo + hi) / 2;
        if (cp < table[mid].lo) hi = mid;
        else if (cp > table[mid].hi) lo = mid + 1;
        else return true;
    }
    return false;
}

enum Class : uint8_t { kOther = 0, kLetter = 1, kNumber = 2, kSpace = 3, kNewline = 4 };

Class classify(uint32_t cp) {
    if (cp == kInvalid) return kOther;
    if (cp < 0x80) {
        if ((cp | 0x20) >= 'a' && (cp | 0x20) <= 'z') return kLetter;
        if (cp >= '0' && cp <= '9') return kNumber;
        if (cp == '\r' || cp == '\n') return kNewline;
        if (cp == ' ' || (cp >= 0x09 && cp <= 0x0D)) return kSpace;
        return kOther;
    }
    if (in_ranges(qwen3_tables::kLetters, cp)) return kLetter;
    if (in_ranges(qwen3_tables::kNumbers, cp)) return kNumber;
    if (in_ranges(qwen3_tables::kWhiteSpace, cp)) return kSpace;
    return kOther;
}

inline bool is_whitespace(Class c) { return c == kSpace || c == kNewline; }

// ---------------------------------------------------------------------------------------------
// UTF-8
// ---------------------------------------------------------------------------------------------

// Decodes one code point at s[i]; advances i. An invalid sequence yields kInvalid for ONE byte.
uint32_t decode(std::string_view s, std::size_t& i) {
    const auto b0 = static_cast<unsigned char>(s[i]);
    if (b0 < 0x80) { ++i; return b0; }
    int len;
    uint32_t cp;
    uint32_t min;
    if ((b0 & 0xE0) == 0xC0) { len = 2; cp = b0 & 0x1F; min = 0x80; }
    else if ((b0 & 0xF0) == 0xE0) { len = 3; cp = b0 & 0x0F; min = 0x800; }
    else if ((b0 & 0xF8) == 0xF0) { len = 4; cp = b0 & 0x07; min = 0x10000; }
    else { ++i; return kInvalid; }
    if (i + len > s.size()) { ++i; return kInvalid; }
    for (int k = 1; k < len; ++k) {
        const auto b = static_cast<unsigned char>(s[i + k]);
        if ((b & 0xC0) != 0x80) { ++i; return kInvalid; }
        cp = (cp << 6) | (b & 0x3F);
    }
    if (cp < min || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) { ++i; return kInvalid; }
    i += len;
    return cp;
}

void encode_utf8(uint32_t cp, std::string& out) {
    if (cp < 0x80) out.push_back(static_cast<char>(cp));
    else if (cp < 0x800) {
        out.push_back(static_cast<char>(0xC0 | (cp >> 6)));
        out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
    } else if (cp < 0x10000) {
        out.push_back(static_cast<char>(0xE0 | (cp >> 12)));
        out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
    } else {
        out.push_back(static_cast<char>(0xF0 | (cp >> 18)));
        out.push_back(static_cast<char>(0x80 | ((cp >> 12) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
    }
}

// ---------------------------------------------------------------------------------------------
// NFC (UAX #15): full canonical decomposition, canonical ordering, canonical composition.
// ---------------------------------------------------------------------------------------------

constexpr uint32_t kSBase = 0xAC00, kLBase = 0x1100, kVBase = 0x1161, kTBase = 0x11A7;
constexpr uint32_t kLCount = 19, kVCount = 21, kTCount = 28, kNCount = kVCount * kTCount;
constexpr uint32_t kSCount = kLCount * kNCount;

uint8_t combining_class(uint32_t cp) {
    if (cp == kInvalid) return 0;
    const auto* first = std::begin(qwen3_tables::kCombiningClass);
    const auto* last = std::end(qwen3_tables::kCombiningClass);
    const auto* it = std::lower_bound(first, last, cp, [](const auto& e, uint32_t v) { return e.cp < v; });
    return (it != last && it->cp == cp) ? it->ccc : 0;
}

void decompose(uint32_t cp, std::vector<uint32_t>& out) {
    if (cp != kInvalid && cp >= kSBase && cp < kSBase + kSCount) {
        const uint32_t s = cp - kSBase;
        out.push_back(kLBase + s / kNCount);
        out.push_back(kVBase + (s % kNCount) / kTCount);
        if (s % kTCount) out.push_back(kTBase + s % kTCount);
        return;
    }
    const auto* first = std::begin(qwen3_tables::kDecompositions);
    const auto* last = std::end(qwen3_tables::kDecompositions);
    const auto* it = std::lower_bound(first, last, cp, [](const auto& e, uint32_t v) { return e.cp < v; });
    if (it != last && it->cp == cp) {
        out.insert(out.end(), qwen3_tables::kDecompositionPool + it->offset,
                   qwen3_tables::kDecompositionPool + it->offset + it->length);
        return;
    }
    out.push_back(cp);
}

uint32_t compose(uint32_t a, uint32_t b) {
    if (a == kInvalid || b == kInvalid) return 0;
    if (a >= kLBase && a < kLBase + kLCount && b >= kVBase && b < kVBase + kVCount)
        return kSBase + ((a - kLBase) * kVCount + (b - kVBase)) * kTCount;
    if (a >= kSBase && a < kSBase + kSCount && (a - kSBase) % kTCount == 0 && b > kTBase && b < kTBase + kTCount)
        return a + (b - kTBase);
    const auto* first = std::begin(qwen3_tables::kCompositions);
    const auto* last = std::end(qwen3_tables::kCompositions);
    const auto* it = std::lower_bound(first, last, std::make_pair(a, b), [](const auto& e, const std::pair<uint32_t, uint32_t>& v) {
        return e.first < v.first || (e.first == v.first && e.second < v.second);
    });
    return (it != last && it->first == a && it->second == b) ? it->composite : 0;
}

// `raw` normalised to NFC into `out`. Invalid bytes pass through unchanged as blocking starters.
void nfc(std::string_view raw, std::string& out) {
    std::vector<uint32_t> cps;
    std::vector<unsigned char> invalid_bytes;  // in order, one per kInvalid in cps
    cps.reserve(raw.size());
    for (std::size_t i = 0; i < raw.size();) {
        const std::size_t at = i;
        const uint32_t cp = decode(raw, i);
        if (cp == kInvalid) invalid_bytes.push_back(static_cast<unsigned char>(raw[at]));
        decompose(cp, cps);
    }
    // Canonical ordering: a stable sort of each run of non-starters by combining class.
    for (std::size_t i = 0; i < cps.size();) {
        if (combining_class(cps[i]) == 0) { ++i; continue; }
        std::size_t j = i;
        while (j < cps.size() && combining_class(cps[j]) != 0) ++j;
        std::stable_sort(cps.begin() + static_cast<std::ptrdiff_t>(i), cps.begin() + static_cast<std::ptrdiff_t>(j),
                         [](uint32_t x, uint32_t y) { return combining_class(x) < combining_class(y); });
        i = j;
    }
    // Canonical composition.
    std::size_t starter = std::numeric_limits<std::size_t>::max();
    uint8_t last_ccc = 0;
    std::size_t kept = 0;
    for (std::size_t i = 0; i < cps.size(); ++i) {
        const uint32_t cp = cps[i];
        const uint8_t ccc = combining_class(cp);
        if (starter != std::numeric_limits<std::size_t>::max()) {
            // Blocked when an intervening character has ccc 0 or ccc >= this one.
            const bool adjacent = (kept == starter + 1);
            if (adjacent || (last_ccc != 0 && last_ccc < ccc)) {
                if (const uint32_t c = compose(cps[starter], cp)) {
                    cps[starter] = c;
                    continue;
                }
            }
        }
        if (ccc == 0) starter = kept;
        last_ccc = ccc;
        cps[kept++] = cp;
    }
    cps.resize(kept);
    std::size_t next_invalid = 0;
    for (const uint32_t cp : cps) {
        if (cp == kInvalid) out.push_back(static_cast<char>(invalid_bytes[next_invalid++]));
        else encode_utf8(cp, out);
    }
}

bool is_ascii(std::string_view s) {
    for (const char c : s)
        if (static_cast<unsigned char>(c) >= 0x80) return false;
    return true;
}

// ---------------------------------------------------------------------------------------------
// Pre-split: the scanner for kPattern. Alternatives are tried in the pattern's order at each
// position and the first that matches wins, as the reference's backtracking engine does.
// ---------------------------------------------------------------------------------------------

struct Unit {
    uint32_t cp;
    uint32_t begin;  // byte offset in the normalised text
    Class cls;
};

// The case-insensitive contraction letters fold Unicode-wise in the reference: 'ſ' (U+017F)
// matches 's' (probed 2026-12-16). No other code point folds to s, t, r, e, v, m, l or d.
inline uint32_t fold(uint32_t cp) {
    if (cp == 0x017F) return 's';
    if (cp >= 'A' && cp <= 'Z') return cp | 0x20;
    return cp;
}

// Length in units of the piece starting at units[i].
std::size_t piece_length(const std::vector<Unit>& u, std::size_t i) {
    const std::size_t n = u.size();
    auto cls = [&](std::size_t k) { return u[k].cls; };

    // (?i:'s|'t|'re|'ve|'m|'ll|'d)
    if (u[i].cp == '\'' && i + 1 < n) {
        const uint32_t c1 = fold(u[i + 1].cp);
        if (c1 == 's' || c1 == 't' || c1 == 'm' || c1 == 'd') return 2;
        if (i + 2 < n) {
            const uint32_t c2 = fold(u[i + 2].cp);
            if ((c1 == 'r' || c1 == 'v') && c2 == 'e') return 3;
            if (c1 == 'l' && c2 == 'l') return 3;
        }
    }
    // [^\r\n\p{L}\p{N}]?\p{L}+
    {
        std::size_t j = i;
        if (cls(j) != kLetter && cls(j) != kNumber && cls(j) != kNewline && j + 1 < n && cls(j + 1) == kLetter) ++j;
        if (cls(j) == kLetter) {
            while (j < n && cls(j) == kLetter) ++j;
            return j - i;
        }
    }
    // \p{N}
    if (cls(i) == kNumber) return 1;
    // ` ?[^\s\p{L}\p{N}]+[\r\n]*`
    {
        std::size_t j = i;
        if (u[j].cp == ' ' && j + 1 < n && cls(j + 1) == kOther) ++j;
        if (cls(j) == kOther) {
            while (j < n && cls(j) == kOther) ++j;
            while (j < n && cls(j) == kNewline) ++j;
            return j - i;
        }
    }
    // The three whitespace alternatives, over the maximal whitespace run W starting here.
    std::size_t end = i;
    while (end < n && is_whitespace(cls(end))) ++end;
    const std::size_t run = end - i;  // >= 1: every other class was handled above
    // \s*[\r\n]+ : up to and including the run's last newline.
    for (std::size_t k = end; k > i; --k)
        if (cls(k - 1) == kNewline) return k - i;
    // \s+(?!\S) : the whole run at the end of the text, else all but its last character.
    if (end == n) return run;
    if (run >= 2) return run - 1;
    // \s+
    return run;
}

// ---------------------------------------------------------------------------------------------
// tokenizer.json
// ---------------------------------------------------------------------------------------------

[[noreturn]] void refuse(const std::string& what) {
    throw std::runtime_error("qwen3 tokenizer.json: " + what);
}

std::string_view str(yyjson_val* v, const char* what) {
    if (!yyjson_is_str(v)) refuse(std::string(what) + " is not a string");
    return {yyjson_get_str(v), yyjson_get_len(v)};
}

void expect_str(yyjson_val* obj, const char* key, std::string_view want, const char* where) {
    if (str(yyjson_obj_get(obj, key), key) != want)
        refuse(std::string(where) + "." + key + " is not \"" + std::string(want) + "\"");
}

void expect_bool(yyjson_val* obj, const char* key, bool want, const char* where) {
    yyjson_val* v = yyjson_obj_get(obj, key);
    if (!yyjson_is_bool(v) || yyjson_get_bool(v) != want)
        refuse(std::string(where) + "." + key + " is not " + (want ? "true" : "false"));
}

void expect_empty_or_null(yyjson_val* obj, const char* key, const char* where) {
    yyjson_val* v = yyjson_obj_get(obj, key);
    if (!(yyjson_is_null(v) || (yyjson_is_str(v) && yyjson_get_len(v) == 0)))
        refuse(std::string(where) + "." + key + " is set");
}

// GPT-2's byte-level alphabet: printable bytes stand for themselves, the rest map to U+0100...
std::string byte_level_char(unsigned b) {
    const bool printable = (b >= 33 && b <= 126) || (b >= 161 && b <= 172) || (b >= 174);
    uint32_t cp = b;
    if (!printable) {
        uint32_t shifted = 0;
        for (unsigned x = 0; x < b; ++x)
            if (!((x >= 33 && x <= 126) || (x >= 161 && x <= 172) || (x >= 174))) ++shifted;
        cp = 256 + shifted;
    }
    std::string s;
    encode_utf8(cp, s);
    return s;
}

}  // namespace

Tokenizer::Tokenizer(const std::string& path) {
    std::ifstream file(path, std::ios::binary);
    if (!file) refuse("cannot open " + path);
    std::stringstream buffer;
    buffer << file.rdbuf();
    const std::string text = buffer.str();
    yyjson_read_err err{};
    std::unique_ptr<yyjson_doc, void (*)(yyjson_doc*)> doc(
        yyjson_read_opts(const_cast<char*>(text.data()), text.size(), 0, nullptr, &err), yyjson_doc_free);
    if (!doc) refuse(std::string("not JSON: ") + err.msg);
    yyjson_val* root = yyjson_doc_get_root(doc.get());

    yyjson_val* normalizer = yyjson_obj_get(root, "normalizer");
    expect_str(normalizer, "type", "NFC", "normalizer");

    yyjson_val* pre = yyjson_obj_get(root, "pre_tokenizer");
    expect_str(pre, "type", "Sequence", "pre_tokenizer");
    yyjson_val* steps = yyjson_obj_get(pre, "pretokenizers");
    if (yyjson_arr_size(steps) != 2) refuse("pre_tokenizer is not [Split, ByteLevel]");
    yyjson_val* split = yyjson_arr_get(steps, 0);
    expect_str(split, "type", "Split", "pre_tokenizer[0]");
    expect_str(yyjson_obj_get(split, "pattern"), "Regex", kPattern, "pre_tokenizer[0].pattern");
    expect_str(split, "behavior", "Isolated", "pre_tokenizer[0]");
    expect_bool(split, "invert", false, "pre_tokenizer[0]");
    yyjson_val* byte_level = yyjson_arr_get(steps, 1);
    expect_str(byte_level, "type", "ByteLevel", "pre_tokenizer[1]");
    expect_bool(byte_level, "add_prefix_space", false, "pre_tokenizer[1]");
    expect_bool(byte_level, "use_regex", false, "pre_tokenizer[1]");

    yyjson_val* model = yyjson_obj_get(root, "model");
    expect_str(model, "type", "BPE", "model");
    expect_bool(model, "byte_fallback", false, "model");
    expect_bool(model, "ignore_merges", false, "model");
    expect_empty_or_null(model, "continuing_subword_prefix", "model");
    expect_empty_or_null(model, "end_of_word_suffix", "model");
    if (!yyjson_is_null(yyjson_obj_get(model, "dropout"))) refuse("model.dropout is set");

    std::unordered_map<std::string, int32_t> vocab;
    yyjson_val* vocab_obj = yyjson_obj_get(model, "vocab");
    if (!yyjson_is_obj(vocab_obj)) refuse("model.vocab is not an object");
    vocab.reserve(yyjson_obj_size(vocab_obj));
    yyjson_obj_iter vit = yyjson_obj_iter_with(vocab_obj);
    for (yyjson_val* key; (key = yyjson_obj_iter_next(&vit));) {
        yyjson_val* id = yyjson_obj_iter_get_val(key);
        if (!yyjson_is_uint(id)) refuse("model.vocab has a non-integer id");
        vocab.emplace(std::string(str(key, "vocab key")), static_cast<int32_t>(yyjson_get_uint(id)));
    }
    auto lookup = [&](const std::string& token, const char* what) {
        const auto it = vocab.find(token);
        if (it == vocab.end()) refuse(std::string(what) + " \"" + token + "\" is not in the vocab");
        return it->second;
    };
    for (unsigned b = 0; b < 256; ++b) byte_token_[b] = lookup(byte_level_char(b), "byte");

    yyjson_val* merges = yyjson_obj_get(model, "merges");
    if (!yyjson_is_arr(merges)) refuse("model.merges is not an array");
    merges_.reserve(yyjson_arr_size(merges));
    std::size_t rank = 0;
    yyjson_arr_iter mit = yyjson_arr_iter_with(merges);
    for (yyjson_val* pair; (pair = yyjson_arr_iter_next(&mit)); ++rank) {
        if (!yyjson_is_arr(pair) || yyjson_arr_size(pair) != 2) refuse("model.merges entry is not a [left, right] pair");
        const std::string left(str(yyjson_arr_get(pair, 0), "merge"));
        const std::string right(str(yyjson_arr_get(pair, 1), "merge"));
        const int32_t a = lookup(left, "merge part"), b = lookup(right, "merge part");
        const int32_t merged = lookup(left + right, "merge result");
        const uint64_t k = (static_cast<uint64_t>(static_cast<uint32_t>(a)) << 32) | static_cast<uint32_t>(b);
        merges_.emplace(k, std::make_pair(static_cast<int32_t>(rank), merged));  // first (lowest) rank wins
    }

    yyjson_val* added = yyjson_obj_get(root, "added_tokens");
    if (!yyjson_is_arr(added)) refuse("added_tokens is not an array");
    yyjson_arr_iter ait = yyjson_arr_iter_with(added);
    for (yyjson_val* token; (token = yyjson_arr_iter_next(&ait));) {
        expect_bool(token, "normalized", false, "added_tokens[]");
        expect_bool(token, "lstrip", false, "added_tokens[]");
        expect_bool(token, "rstrip", false, "added_tokens[]");
        expect_bool(token, "single_word", false, "added_tokens[]");
        const std::string content(str(yyjson_obj_get(token, "content"), "added_tokens[].content"));
        if (content.empty() || content[0] != '<') refuse("added token \"" + content + "\" does not start with '<'");
        yyjson_val* id = yyjson_obj_get(token, "id");
        if (!yyjson_is_uint(id)) refuse("added_tokens[].id is not an integer");
        added_.emplace_back(content, static_cast<int32_t>(yyjson_get_uint(id)));
    }
    // Longest first, so the first match at a position is the longest (the reference matches
    // leftmost-longest).
    std::sort(added_.begin(), added_.end(), [](const auto& x, const auto& y) { return x.first.size() > y.first.size(); });

    yyjson_val* post = yyjson_obj_get(root, "post_processor");
    expect_str(post, "type", "Sequence", "post_processor");
    yyjson_val* processors = yyjson_obj_get(post, "processors");
    if (yyjson_arr_size(processors) != 2) refuse("post_processor is not [ByteLevel, TemplateProcessing]");
    yyjson_val* templ = yyjson_arr_get(processors, 1);
    expect_str(templ, "type", "TemplateProcessing", "post_processor[1]");
    yyjson_val* single = yyjson_obj_get(templ, "single");
    if (yyjson_arr_size(single) != 2) refuse("post_processor single template is not [A, <|endoftext|>]");
    if (str(yyjson_obj_get(yyjson_obj_get(yyjson_arr_get(single, 0), "Sequence"), "id"), "template") != "A")
        refuse("post_processor single template does not start with the sequence");
    if (str(yyjson_obj_get(yyjson_obj_get(yyjson_arr_get(single, 1), "SpecialToken"), "id"), "template") != "<|endoftext|>")
        refuse("post_processor single template does not end with <|endoftext|>");
    for (const auto& [content, id] : added_)
        if (content == "<|endoftext|>") eos_ = id;
    if (eos_ < 0) refuse("<|endoftext|> is not an added token");
}

void Tokenizer::bpe(std::string_view piece, std::vector<int32_t>& out) const {
    // shortcut: no per-piece cache; add one if tokenising shows in profiles of large writes.
    std::vector<int32_t> symbols;
    symbols.reserve(piece.size());
    for (const char c : piece) symbols.push_back(byte_token_[static_cast<unsigned char>(c)]);
    while (symbols.size() > 1) {
        int32_t best_rank = std::numeric_limits<int32_t>::max();
        uint64_t best_key = 0;
        int32_t best_merged = -1;
        for (std::size_t i = 0; i + 1 < symbols.size(); ++i) {
            const uint64_t k = (static_cast<uint64_t>(static_cast<uint32_t>(symbols[i])) << 32) | static_cast<uint32_t>(symbols[i + 1]);
            const auto it = merges_.find(k);
            if (it != merges_.end() && it->second.first < best_rank) {
                best_rank = it->second.first;
                best_key = k;
                best_merged = it->second.second;
            }
        }
        if (best_merged < 0) break;
        // Merge every non-overlapping occurrence of the best pair, left to right.
        std::size_t w = 0;
        for (std::size_t i = 0; i < symbols.size();) {
            if (i + 1 < symbols.size() &&
                ((static_cast<uint64_t>(static_cast<uint32_t>(symbols[i])) << 32) | static_cast<uint32_t>(symbols[i + 1])) == best_key) {
                symbols[w++] = best_merged;
                i += 2;
            } else {
                symbols[w++] = symbols[i++];
            }
        }
        symbols.resize(w);
    }
    out.insert(out.end(), symbols.begin(), symbols.end());
}

void Tokenizer::encode_segment(std::string_view raw, std::vector<int32_t>& out, std::size_t limit) const {
    std::string normalised;
    std::string_view text = raw;
    if (!is_ascii(raw)) {
        normalised.reserve(raw.size());
        nfc(raw, normalised);
        text = normalised;
    }
    std::vector<Unit> units;
    units.reserve(text.size());
    for (std::size_t i = 0; i < text.size();) {
        const auto begin = static_cast<uint32_t>(i);
        const uint32_t cp = decode(text, i);
        units.push_back({cp, begin, classify(cp)});
    }
    for (std::size_t i = 0; i < units.size() && out.size() < limit;) {
        const std::size_t len = piece_length(units, i);
        const std::size_t from = units[i].begin;
        const std::size_t to = (i + len < units.size()) ? units[i + len].begin : text.size();
        bpe(text.substr(from, to - from), out);
        i += len;
    }
}

std::vector<int32_t> Tokenizer::encode(std::string_view text, std::size_t max_tokens) const {
    if (max_tokens < 1) throw std::invalid_argument("qwen3 tokenizer: max_tokens must be at least 1");
    const std::size_t limit = max_tokens - 1;  // room for <|endoftext|>
    std::vector<int32_t> out;
    std::size_t start = 0;
    for (std::size_t i = 0; i < text.size() && out.size() < limit;) {
        if (text[i] == '<') {
            const auto hit = std::find_if(added_.begin(), added_.end(), [&](const auto& t) {
                return text.compare(i, t.first.size(), t.first) == 0;
            });
            if (hit != added_.end()) {
                if (i > start) encode_segment(text.substr(start, i - start), out, limit);
                if (out.size() < limit) out.push_back(hit->second);
                i += hit->first.size();
                start = i;
                continue;
            }
        }
        ++i;
    }
    if (start < text.size() && out.size() < limit) encode_segment(text.substr(start), out, limit);
    if (out.size() > limit) out.resize(limit);
    out.push_back(eos_);
    return out;
}

}  // namespace qwen3
