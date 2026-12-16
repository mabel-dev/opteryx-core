// build_column_inputs (rugo/src/parquet/_column_input_build.hpp) reads a
// column's validity per LOGICAL row (CLAUDE.md §11), for every shape.
//
// WHY THE C++ LAYER: draken's take/slice copy an ARRAY or VECTOR_FP16 into a
// fresh identity-selection vector, so no Python-built vector has a permuted
// selection; this one is built by hand. Until 2026-12-16 the depth-1 ARRAY and
// VECTOR_FP16 branches read `validity[selection[j]]`, which gave row j another
// row's null-ness whenever the selection was not the identity.
//
// Run with `make column-input-build-test` (part of `make q`).
#include <cstdio>
#include <cstdlib>
#include <vector>

#include "_column_input_build.hpp"

using namespace rugo_pq_write;

static int failures = 0;
#define CHECK(cond, what)                                    \
  do {                                                       \
    if (!(cond)) {                                           \
      std::printf("FAIL %s (line %d)\n", what, __LINE__);    \
      ++failures;                                            \
    } else {                                                 \
      std::printf("%s   OK\n", what);                        \
    }                                                        \
  } while (0)

// Physical rows 0..2; the selection shows them as logical rows {2, 0, 1}.
static const uint32_t kSel[3] = {2, 0, 1};
// Logical rows 0 and 1 valid, logical row 2 (physical row 1) null.
static uint8_t kValidity[1] = {0b011};

static DrakenVector vec(void *data, DrakenType t, const uint32_t *sel, uint8_t *validity) {
  DrakenVector v{};
  v.data = data;
  v.selection = sel;
  v.data_length = 3;
  v.length = 3;
  v.validity = validity;
  v.type = t;
  v.flags = 0;
  return v;
}

static BuiltColumns build(const VectorOwner &own) {
  std::vector<RowRange> ranges(1);
  ranges[0].columns.push_back(&own);
  ranges[0].length = 3;
  BuildOptions opt;
  BuiltColumns out;
  build_column_inputs({"c"}, ranges, opt, nullptr, out);
  return out;
}

static std::vector<uint8_t> defs(const ColumnInput &ci) {
  return std::vector<uint8_t>(ci.def_levels, ci.def_levels + ci.num_levels);
}

int main() {
  // ARRAY<INT64>: physical lists [1,2], null-slot [], [3]; logical [3], [1,2], NULL.
  {
    static int32_t offs[4] = {0, 2, 2, 3};
    static int64_t elems[3] = {1, 2, 3};
    static const uint32_t ident[3] = {0, 1, 2};
    VectorOwner child(vec(elems, DRAKEN_INT64, ident, nullptr), OwnedBuffer<void>(nullptr),
                      OwnedBuffer<uint8_t>(nullptr));
    VectorOwner arr(vec(offs, DRAKEN_ARRAY, kSel, kValidity), OwnedBuffer<void>(nullptr),
                    OwnedBuffer<uint8_t>(nullptr));
    arr.child_owner.reset(new VectorOwner(std::move(child)));
    BuiltColumns out = build(arr);
    // logical row 0 -> [3] (def 3), row 1 -> [1,2] (def 3,3), row 2 -> null (def 0)
    CHECK(defs(out.cols[0]) == (std::vector<uint8_t>{3, 3, 3, 0}), "ARRAY null-ness follows the logical row");
    std::vector<int64_t> got(out.cols[0].i64, out.cols[0].i64 + out.cols[0].num_elements);
    CHECK(got == (std::vector<int64_t>{3, 1, 2}), "ARRAY elements follow the selection");
  }
  // ARRAY with no child (every list null or empty): offsets all equal.
  {
    static int32_t offs[4] = {0, 0, 0, 0};
    VectorOwner arr(vec(offs, DRAKEN_ARRAY, kSel, kValidity), OwnedBuffer<void>(nullptr),
                    OwnedBuffer<uint8_t>(nullptr));
    BuiltColumns out = build(arr);
    CHECK(defs(out.cols[0]) == (std::vector<uint8_t>{1, 1, 0}), "childless ARRAY null-ness follows the logical row");
  }
  // VECTOR_FP16, dimension 1: physical halves 1.0, 2.0, 3.0; logical 3.0, 1.0, NULL.
  {
    static uint16_t halves[3] = {0x3C00, 0x4000, 0x4200};
    static LogicalType lt;
    lt.kind = LogicalKind::VECTOR;
    lt.dimension = 1;
    VectorOwner fp(vec(halves, DRAKEN_VECTOR_FP16, kSel, kValidity), OwnedBuffer<void>(nullptr),
                   OwnedBuffer<uint8_t>(nullptr));
    fp.logical_type = &lt;
    BuiltColumns out = build(fp);
    CHECK(defs(out.cols[0]) == (std::vector<uint8_t>{2, 2, 0}), "VECTOR_FP16 null-ness follows the logical row");
  }
  if (failures) {
    std::printf("COLUMN INPUT BUILD: %d FAILED\n", failures);
    return 1;
  }
  std::printf("COLUMN INPUT BUILD PASS\n");
  return 0;
}
