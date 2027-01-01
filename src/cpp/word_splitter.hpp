// Splits text into the terms a text index stores and searches (BM25, MATCH ... AGAINST).
//
//   - A word is a run of letters, digits and combining marks. Everything else separates words,
//     apostrophes included.
//   - Words joined by a single '-', '.' or '_' are stored as the whole string and as each word:
//     CVE-2026-1234 -> cve-2026-1234, cve, 2026, 1234.
//   - Terms are NFC and lowercased by draken's Unicode 16 table.
//   - LONG TERMS ARE TRUNCATED to their first kMaxTermChars characters (code points, not bytes),
//     so terms that agree that far are the same term.
//
// Terms come out in text order, a whole string before its words, repeats kept. Changing any of
// this makes stored terms disagree with searched ones: every text index must then be refilled.
//
// shortcut: scripts written without spaces (Chinese, Japanese, Thai) split only at punctuation, so
// a clause is one truncated term; segment them when such text has to be searchable.
#pragma once

#include "core/unicode_lowercase.h"
#include "unicode_text.hpp"
#include "word_splitter_tables.h"

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace word_splitter {

inline constexpr std::size_t kMaxTermChars = 16;

inline bool is_word_char(uint32_t cp) {
    if (cp < 0x80) return ((cp | 0x20) >= 'a' && (cp | 0x20) <= 'z') || (cp >= '0' && cp <= '9');
    if (cp == unicode_text::kInvalid) return false;
    return unicode_text::in_ranges(qwen3_tables::kLetters, cp) ||
           unicode_text::in_ranges(qwen3_tables::kNumbers, cp) ||
           unicode_text::in_ranges(word_splitter_tables::kMarks, cp);
}

inline bool is_joiner(char c) { return c == '-' || c == '.' || c == '_'; }

class WordSplitter {
public:
    // Calls emit(std::string_view term) for each term. The view is valid only during the call.
    // Bytes that are not valid UTF-8 separate words.
    template <typename Emit>
    void split(std::string_view raw, Emit&& emit) {
        each_string(raw, [&](std::string_view whole, bool joined, std::string_view) {
            emit_term(whole, emit);
            if (joined) emit_segments(whole, emit);
        });
    }

    // Calls visit(whole string, its terms, whether it was cut) for each string of a query. A
    // joined string is looked up whole, so `CVE-2026-10039` does not find every `2026`; its
    // segments are looked up too only when the whole is cut, to tell apart strings that start
    // the same.
    //
    // `*` straight after a string finds what starts with it: `fail*` is the term `fail*`, and
    // `cve-*` the term `cve-*`. No stored term holds a `*`. A term already at the full length
    // has nothing after it to leave open, so a cut one carries no `*`.
    template <typename Visit>
    void search(std::string_view raw, Visit&& visit) {
        std::vector<std::string> terms;
        auto keep = [&](std::string_view term) { terms.emplace_back(term); };
        each_string(raw, [&](std::string_view whole, bool joined, std::string_view after) {
            terms.clear();
            const bool cut = emit_term(whole, keep);
            if (cut && joined) emit_segments(whole, keep);
            const bool open = after.starts_with('*');
            const bool open_joiner = after.size() > 1 && is_joiner(after[0]) && after[1] == '*';
            if (cut ? joined && open : open || open_joiner) {
                std::string& last = terms.back();
                if (open_joiner && chars_in(last) < kMaxTermChars) last += after[0];
                if (chars_in(last) < kMaxTermChars) last += '*';
            }
            visit(whole, terms, cut);
        });
    }

private:
    static std::size_t chars_in(std::string_view term) {
        std::size_t chars = 0;
        for (std::size_t i = 0; i < term.size(); ++chars) unicode_text::decode(term, i);
        return chars;
    }

    // Calls visit(string, whether it is joined, the text after it).
    template <typename Visit>
    void each_string(std::string_view raw, Visit&& visit) {
        std::string_view text = raw;
        if (!unicode_text::is_ascii(raw)) {
            normalised_.clear();
            unicode_text::nfc(raw, normalised_);
            text = normalised_;
        }
        for (std::size_t i = 0; i < text.size();) {
            const std::size_t first = word_end(text, i);
            if (first == i) {
                unicode_text::decode(text, i);
                continue;
            }
            std::size_t end = first;
            while (end < text.size() && is_joiner(text[end])) {
                const std::size_t next = word_end(text, end + 1);
                if (next == end + 1) break;  // a joiner with no word after it joins nothing
                end = next;
            }
            visit(text.substr(i, end - i), end != first, text.substr(end));
            i = end;
        }
    }

    template <typename Emit>
    void emit_segments(std::string_view whole, Emit& emit) {
        for (std::size_t k = 0; k < whole.size();) {
            const std::size_t stop = word_end(whole, k);
            emit_term(whole.substr(k, stop - k), emit);
            k = stop + 1;  // past the joiner
        }
    }

    static std::size_t word_end(std::string_view text, std::size_t i) {
        while (i < text.size()) {
            std::size_t next = i;
            if (!is_word_char(unicode_text::decode(text, next))) break;
            i = next;
        }
        return i;
    }

    // Returns whether the word was cut.
    template <typename Emit>
    bool emit_term(std::string_view word, Emit& emit) {
        term_.clear();
        std::size_t i = 0;
        for (std::size_t chars = 0; i < word.size() && chars < kMaxTermChars; ++chars)
            unicode_text::encode_utf8(draken_unicode::lowercase(unicode_text::decode(word, i)), term_);
        emit(std::string_view(term_));
        return i < word.size();
    }

    std::string normalised_;
    std::string term_;
};

}  // namespace word_splitter
