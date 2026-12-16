// Qwen3 tokenizer: text -> token ids, exactly as HF `tokenizers` encodes it for Qwen3-Embedding.
// docs/QWEN3_EMBEDDING_DESIGN.md §3.3. No Python, no regex engine, no allocation per call beyond
// the output and a few reused buffers.
//
// Stages, in the reference's order:
//   1. added tokens ("<|endoftext|>", ...) are cut out of the raw text first and map to their ids;
//   2. each run between them is NFC-normalised (Unicode 16, qwen3_tokenizer_tables.h);
//   3. a pre-split into pieces by a hand-written scanner equivalent to the reference's pattern
//      (kPattern below; the loader refuses a tokenizer.json with any other);
//   4. each piece's bytes go through byte-level BPE (rank-ordered merges);
//   5. truncate to max_tokens - 1, then append <|endoftext|> (the reference's post-processor).
//
// Bytes that are not valid UTF-8 (a VARBINARY operand) have no reference behaviour, since the
// reference takes Python str. Each such byte is one character of the "other" class (not a letter,
// number or whitespace) that NFC leaves alone, and it keeps its own byte for BPE.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace qwen3 {

class Tokenizer {
public:
    // Loads tokenizer.json, refusing (std::runtime_error naming the field) any file whose
    // normaliser, pre-tokeniser, model or post-processor is not the shape implemented here.
    explicit Tokenizer(const std::string& tokenizer_json_path);

    // Token ids for `text`, at most `max_tokens` (>= 1) including the trailing <|endoftext|>.
    std::vector<int32_t> encode(std::string_view text, std::size_t max_tokens) const;

    int32_t eos_id() const { return eos_; }

private:
    void encode_segment(std::string_view raw, std::vector<int32_t>& out, std::size_t limit) const;
    void bpe(std::string_view piece, std::vector<int32_t>& out) const;

    int32_t byte_token_[256];
    // (left id << 32 | right id) -> (rank, merged id)
    std::unordered_map<uint64_t, std::pair<int32_t, int32_t>> merges_;
    std::vector<std::pair<std::string, int32_t>> added_;  // content, id
    int32_t eos_ = -1;
};

}  // namespace qwen3
