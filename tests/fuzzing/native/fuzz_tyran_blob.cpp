// Fuzz tyran's program decoder: arbitrary blob in, no crash out.
//
// A program blob is bytes tyran did not necessarily write: `tyran.Regex(blob)`
// takes any bytes from Python, and plans carry blobs between processes.
// program.h states the contract this holds the decoder to — "A blob that fails
// validation is refused: the matcher never has to bounds-check a jump target or
// a class index." So a blob decode accepts must run to completion on any
// subject under ASan and UBSan.
//
// THE ORACLE IS THE SANITIZER. A refused blob is a pass, and so is a blob the
// matcher refuses while running it: decode checks the layout, not every path
// through the instructions, so the consumers of a match throw
// std::runtime_error on impossible match bounds. A decoded blob's answers are not
// checked (a mutated program is a different program); only a crash, a hang, a
// sanitizer report or any other exception fails.
//
// Input: u16 little-endian blob length + blob, then subjects as u16 length +
// bytes until the end.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

#include "tyran/matcher.h"
#include "tyran/program.h"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size < 2) return 0;
    size_t blob_size = std::min<size_t>(data[0] | (size_t(data[1]) << 8), size - 2);
    const uint8_t* blob = data + 2;
    size_t at = 2 + blob_size;

    tyran::Program program;
    std::string error;
    if (!tyran::decode(blob, blob_size, program, error)) return 0;

    std::vector<std::string> subjects;
    while (at + 2 <= size && subjects.size() < 32) {
        size_t n = std::min<size_t>(data[at] | (size_t(data[at + 1]) << 8), size - at - 2);
        at += 2;
        subjects.emplace_back(reinterpret_cast<const char*>(data + at), n);
        at += n;
    }
    subjects.emplace_back();

    tyran::Matcher matcher(program);
    const bool match_only = tyran::match_only(program.tier);
    // find fills as many slots as the caller asks for; asking for at most 16
    // groups keeps a mutated group_count from sizing this harness's buffer.
    const uint32_t slots = 2 * (std::min<uint32_t>(program.group_count, 15) + 1);
    std::vector<size_t> caps(slots);
    for (const std::string& s : subjects) {
        const auto* p = reinterpret_cast<const uint8_t*>(s.data());
        try {
            matcher.is_match(p, s.size());
            if (match_only) continue;
            matcher.count(p, s.size());
            if (program.has_template) {
                std::string out;
                matcher.replace_all(p, s.size(), out);
            }
            for (uint32_t g = 0; g <= program.group_count && g < 16; ++g) {
                size_t begin = 0, len = 0;
                matcher.extract(p, s.size(), g, begin, len);
            }
            for (size_t start = 0; start <= s.size(); start += 1 + s.size() / 4) {
                matcher.find(p, s.size(), start, caps.data(), slots);
            }
        } catch (const std::runtime_error&) {
            return 0; // the matcher refused the program: a pass
        }
    }
    return 0;
}
