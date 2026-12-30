// VectorRowsFromLevelRuns: which FINITE_VECTOR pages are decided from their level runs.
//
// Python cannot see this: a page the runs do not decide is read by the level walk, with
// the same answer. Run with `make vector-rows-test` (or tests/rugo/test_vector_rows.py).
#include <cstdint>
#include <cstdio>
#include <vector>

#include "decode_encodings.hpp"

static int failures = 0;

using Bytes = std::vector<uint8_t>;

// Dimension 3, levels as rugo declares them: null 0, empty list 1, element 2.
static void expect(const char* what, const Bytes& rep, const Bytes& def, int32_t levels,
                   bool proven, const Bytes& rows, int32_t vectors) {
    draken::AppendBuffer<uint8_t> out;
    out.push_back(7);  // an earlier page's row: kept whatever happens
    int32_t present = -1;
    const bool got = VectorRowsFromLevelRuns(rep.data(), rep.size(), def.data(), def.size(),
                                             levels, 3, 2, 1, 2, out, present);
    bool ok = got == proven && out[0] == 7 && out.size() == 1 + (proven ? rows.size() : 0);
    if (ok && proven) {
        ok = present == vectors;
        for (size_t i = 0; i < rows.size(); ++i) ok = ok && out[i + 1] == rows[i];
    }
    std::printf("  %-52s %s\n", what, ok ? "ok" : "FAIL");
    if (!ok) ++failures;
}

int main() {
    const Bytes rep = {2, 0, 4, 1, 4, 0, 4, 1}, def = {6, 2, 2, 0, 6, 2};
    expect("vector, null, vector", rep, def, 7, true, {1, 0, 1}, 2);
    expect("one run of element levels over two rows", {2, 0, 4, 1, 2, 0, 4, 1}, {12, 2}, 6, true, {1, 1}, 2);
    expect("a row's levels split over runs", {2, 0, 2, 1, 2, 1}, {2, 2, 4, 2}, 3, true, {1}, 1);
    expect("all null", {8, 0}, {8, 0}, 4, true, {0, 0, 0, 0}, 0);
    expect("no levels", {}, {}, 0, true, {}, 0);
    expect("a short row", {2, 0, 2, 1, 2, 0, 4, 1}, {10, 2}, 5, false, {}, 0);
    expect("a long row", {2, 0, 6, 1}, {8, 2}, 4, false, {}, 0);
    expect("an empty vector", {4, 0, 4, 1}, {2, 1, 6, 2}, 4, false, {}, 0);
    expect("the page ends inside a row", {2, 0, 2, 1}, {4, 2}, 2, false, {}, 0);
    expect("the page opens inside a row", {4, 1, 2, 0, 4, 1}, {10, 2}, 5, false, {}, 0);
    expect("bit-packed repetition levels", {3, 6}, {6, 2}, 3, false, {}, 0);
    expect("bit-packed definition levels", {2, 0, 4, 1}, {3, 0x2a, 0}, 3, false, {}, 0);
    expect("repetition runs stop short", {2, 0, 2, 1}, {6, 2}, 3, false, {}, 0);
    expect("definition runs stop short", {2, 0, 4, 1}, {4, 2}, 3, false, {}, 0);
    expect("a run with no value byte", {2, 0, 4}, {6, 2}, 3, false, {}, 0);
    expect("a run of no levels", {0, 0, 2, 0, 4, 1}, {6, 2}, 3, false, {}, 0);
    expect("a run header that never ends", {0x80, 0x80, 0x80, 0x80, 0x80, 0}, {6, 2}, 3, false, {}, 0);
    if (failures) { std::printf("%d FAILED\n", failures); return 1; }
    std::printf("ALL PASS\n");
    return 0;
}
