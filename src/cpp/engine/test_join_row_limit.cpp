// src/cpp/engine/test_join_row_limit.cpp — a join build past the uint32 row-id space must
// raise, never wrap an id onto a wrong row.
//
// Drives the real Join2BuildSink with forged row counts, so no case holds 4 billion rows.
// `make join-row-limit-test` builds and runs it.

#include <cstdio>
#include <cstring>
#include <memory>

#include "native_join2.hpp"

using namespace opteryx::engine;
using K = draken::ops::KeyId128;

// The sink's key ids: any value does, nothing here is probed.
extern "C" int draken_key_id128_rows(const CxxMorsel* m, const int32_t*, uint32_t, K* out) {
    for (uint32_t i = 0; i < m->num_rows(); ++i) out[i] = K{};
    return 0;
}
// Referenced by headers this includes; no case here reaches them.
extern "C" CxxMorsel* cxx_hash_c(const CxxMorsel*, const int32_t*, uint32_t) { std::abort(); }
extern "C" void cxx_morsel_delete(CxxMorsel*) { std::abort(); }
extern "C" int cxx_ordinal_bounds_c(const CxxMorsel*, int32_t, int64_t*, int64_t*) { std::abort(); }

static int failures = 0;
static void check(const char* name, bool ok) {
    std::printf("%-52s %s\n", name, ok ? "OK" : "*** FAIL ***");
    if (!ok) ++failures;
}
static bool raised(const ErrCtx& e) {
    return e.code == kErrCodeDataError && e.msg != nullptr && std::strstr(e.msg, "4,294,967,295");
}

// No key and no payload columns: every row is keyed, and only the counts matter.
static Join2BuildSink<K> make_sink() { return Join2BuildSink<K>({}, {}, {}, {}, {}); }

static ErrCtx combine_counts(uint32_t a, uint32_t b, size_t null_rows, uint32_t& total) {
    auto sink = make_sink();
    auto g = sink.make_global();
    ErrCtx err;
    for (uint32_t rows : {a, b}) {
        auto l = sink.make_local(*g);
        auto& local = static_cast<Join2BuildLocal<K>&>(*l);
        local.next_row = rows;
        if (rows == b) {
            local.null_row_m.assign(null_rows, 0);
            local.null_row_r.assign(null_rows, 0);
        }
        sink.combine(*g, *l, err);
    }
    total = static_cast<Join2BuildGlobal<K>&>(*g).total_rows;
    return err;
}

static ErrCtx sink_rows(uint32_t already, uint32_t rows) {
    auto sink = make_sink();
    auto g = sink.make_global();
    auto l = sink.make_local(*g);
    static_cast<Join2BuildLocal<K>&>(*l).next_row = already;
    auto m = std::make_shared<CxxMorsel>();
    m->zero_col_rows = rows;
    ErrCtx err;
    sink.sink(m, *g, *l, err);
    return err;
}

// Rows an unmatched-row source emits over `rows` NULL-keyed build rows, starting 5 short
// of the end. A wrapped cursor starts again from row 0 and never finishes.
template <class Source>
static bool tail_ends(Source& src, Join2Ref& ref, uint32_t rows) {
    Join2BuildGlobal<K> g;
    g.tail_null_rows = rows;
    ref.g = &g;
    auto gs = src.make_global();
    auto ls = src.make_local(*gs);
    using Global = std::conditional_t<std::is_same_v<Source, SemiAntiBuildSource>,
                                      SemiAntiBuildSourceGlobal, UnmatchedBuildSourceGlobal>;
    static_cast<Global&>(*gs).next = rows - 5;
    ErrCtx err;
    MorselPtr out;
    if (src.get_morsel(*gs, *ls, out, err) != SourceResult::HAVE_MORE || out->num_rows() != 5)
        return false;
    return src.get_morsel(*gs, *ls, out, err) == SourceResult::FINISHED && err.code == 0;
}

int main() {
    constexpr uint32_t kMax = UINT32_MAX;
    uint32_t total = 0;

    check("combine: exactly the limit is accepted",
          combine_counts(kMax - 10, 10, 0, total).code == 0 && total == kMax);
    check("combine: one row past the limit raises",
          raised(combine_counts(kMax - 10, 11, 0, total)) && total == kMax - 10);
    check("combine: two half-full workers raise",
          raised(combine_counts(3'000'000'000u, 3'000'000'001u, 0, total)));
    check("combine: NULL-keyed rows count",
          raised(combine_counts(kMax - 10, 9, 2, total)));

    check("sink: exactly the limit is accepted", sink_rows(kMax - 10, 10).code == 0);
    check("sink: a morsel that wraps the counter raises", raised(sink_rows(kMax - 10, 11)));

    Join2Ref ref;
    SemiAntiBuildSource anti(&ref, /*matched=*/false);
    check("anti tail: ends at the limit", tail_ends(anti, ref, kMax));
    auto schema = std::make_shared<CxxMorsel>();
    UnmatchedBuildSource outer(&ref, schema, {});
    check("full outer tail: ends at the limit", tail_ends(outer, ref, kMax));

    std::printf("%s\n", failures == 0 ? "JOIN ROW LIMIT PASS" : "JOIN ROW LIMIT FAIL");
    return failures == 0 ? 0 : 1;
}
