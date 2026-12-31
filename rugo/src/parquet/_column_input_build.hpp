#pragma once
// rugo/src/parquet/_column_input_build.hpp — draken columns -> the writer's ColumnInputs.
//
// The one place a morsel's columns become the encoder's input, in C++ so the
// writer can be driven without Python (rugo standalone; the engine's result
// sink, docs/NATIVE_RESULT_WRITE_PROPOSAL.md). parquet_writer.pxi's `_encode`
// is the Python edge over this: it resolves the options and the column owners,
// then calls build_column_inputs.
//
// A row group is one or more RowRanges (a run of logical rows of one morsel);
// a whole morsel is one range. Each column is read in LOGICAL row order
// (data[selection[i]]), range after range, into a logical-order buffer that
// BuiltColumns owns. Validity is handed over as it is for one range that starts
// at row 0, and otherwise rebuilt for the row group. A dictionary-shaped column
// of an eligible type keeps its dictionary (PRESERVE: the dict values plus the
// per-row codes) when the row group is that one range; across ranges each
// morsel has its own dictionary, so the values are gathered and the writer
// builds the row group's. Strings are StrSlices pointing INTO the source arena
// (or the slot, for an inline string): their bytes are never copied.
//
// Lifetime: every ColumnInput points into BuiltColumns' buffers and into the
// source vectors, so both must outlive the encode (add_row_group /
// WriteParquet). Moving a BuiltColumns keeps the pointers valid (the inner
// vectors' heap buffers move with them).
//
// Errors throw std::invalid_argument (ValueError at the Cython edge), with the
// messages `_encode` raised before this moved here.

#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "core/buffers.h"
#include "core/string_slot.h"
#include "core/vector_owner.h"
#include "logical_type.h"
#include "_parquet_writer.hpp"
#include "half_floats.hpp"
#include "variant_columns.hpp"

namespace rugo_pq_write {

// One run of rows to write: `length` logical rows from `start` of each of a
// morsel's columns (one owner per column, in schema order). A row group is one
// or more ranges, so batching held morsels needs no slice and no combine.
struct RowRange {
  std::vector<const VectorOwner *> columns;  // borrowed; must outlive the encode
  uint32_t start = 0;
  uint32_t length = 0;
};

struct BuildOptions {
  bool use_dict = true;
  // Bloom filters: every eligible column, or the named ones.
  bool bloom_all = false;
  bool bloom_by_name = false;
  std::unordered_set<std::string> bloom_names;
  // ALP: every FLOAT/DOUBLE column, or the named ones (in request order, so the
  // "not in the morsel" error names the first missing one).
  bool alp_all = false;
  bool alp_by_name = false;
  std::vector<std::string> alp_requested;
  // The caller-asserted sort order hint (not verified).
  bool has_sorted_by = false;
  std::string sorted_by;
  bool sorted_descending = false;
  // VECTOR columns as LIST<FLOAT>, not FINITE_VECTOR (ColumnInput::vector_as_list).
  bool vectors_as_lists = false;
  // Rows a VARIANT's shredding is inferred from; 0 = every row.
  size_t variant_sample_rows = 0;
};

// A VARIANT column's shredding, learnt from a file's first row group and kept
// for every later one (the file has one schema). One entry per VARIANT column,
// in column order.
struct VariantShredState {
  std::vector<rugo::variant::ShredType> shred;
  bool known = false;
};

// (physical type, is_utf8, logical kind, is_unsigned) of one ColumnInput, for
// bounds decoding. `has` is false for a VARIANT leaf, which carries no bound.
struct ColumnKind {
  bool has = false;
  int type = 0;
  bool is_utf8 = false;
  int logical = 0;
  bool is_unsigned = false;
};

struct BuiltColumns {
  std::vector<ColumnInput> cols;
  std::vector<size_t> owners;  // the source column each ColumnInput was written from
  std::vector<ColumnKind> kinds;

  // Owning logical-order buffers the ColumnInputs point into.
  std::vector<std::vector<int32_t>> i32_store;
  std::vector<std::vector<int64_t>> i64_store;
  std::vector<std::vector<float>> f32_store;
  std::vector<std::vector<double>> f64_store;
  std::vector<std::vector<uint8_t>> bool_store;
  std::vector<std::vector<StrSlice>> str_store;
  std::vector<std::vector<uint8_t>> dec_store;    // raw native-endian unscaled bytes
  std::vector<std::vector<uint8_t>> null_store;   // synthesized all-null validity masks
  std::vector<std::vector<uint8_t>> level_store;  // array rep/def level buffers
  std::vector<std::vector<uint32_t>> codes_store; // per-row dict codes (preserve path)
  std::vector<std::vector<uint32_t>> row_offset_store;  // array row->level / row->element offsets
  // VARIANT columns, written as their shredded leaves: each owns the buffers
  // its leaves point into.
  std::vector<std::shared_ptr<VariantColumn>> variants;
};

namespace column_build_detail {

inline std::string quoted(const std::string &name) { return "'" + name + "'"; }

inline bool bit_set(const uint8_t *bits, size_t i) { return (bits[i >> 3] >> (i & 7)) & 1; }

// Floor division for a positive divisor (Python `//` semantics).
inline int64_t floordiv_pos(int64_t a, int64_t b) {
  int64_t q = a / b;
  if (a % b != 0 && a < 0) q -= 1;
  return q;
}

inline void put_u32le(uint8_t *dst, size_t off, uint32_t v) {
  dst[off] = static_cast<uint8_t>(v & 0xFF);
  dst[off + 1] = static_cast<uint8_t>((v >> 8) & 0xFF);
  dst[off + 2] = static_cast<uint8_t>((v >> 16) & 0xFF);
  dst[off + 3] = static_cast<uint8_t>((v >> 24) & 0xFF);
}

inline StrSlice slice_of(const DrakenStringArena *arena, uint32_t physical) {
  const DrakenStringSlot *slot = &arena->slots[physical];
  StrSlice ss;
  ss.ptr = str_data(slot, arena->arena);
  ss.len = str_length(slot);
  return ss;
}

inline bool is_int_type(DrakenType t) {
  return t == DRAKEN_INT8 || t == DRAKEN_INT16 || t == DRAKEN_INT32 || t == DRAKEN_INT64 ||
         t == DRAKEN_UINT8 || t == DRAKEN_UINT16 || t == DRAKEN_UINT32 || t == DRAKEN_UINT64;
}

inline bool is_string_leaf(DrakenType t) {
  return t == DRAKEN_VARCHAR || t == DRAKEN_NVARCHAR || t == DRAKEN_VARBINARY ||
         t == DRAKEN_VARIANT;
}

// Equality-friendly types get a bloom filter (FLOAT/BOOL/INTERVAL do not).
inline bool bloom_eligible(DrakenType t) {
  return t == DRAKEN_INT8 || t == DRAKEN_INT16 || t == DRAKEN_INT32 || t == DRAKEN_INT64 ||
         t == DRAKEN_DATE32 || t == DRAKEN_TIMESTAMP64 || t == DRAKEN_TIME32 ||
         t == DRAKEN_TIME64 || t == DRAKEN_DECIMAL || t == DRAKEN_DECIMAL128 ||
         t == DRAKEN_UUID || t == DRAKEN_VARCHAR || t == DRAKEN_NVARCHAR ||
         t == DRAKEN_VARBINARY;
}

// Read one integer/float ARRAY leaf element at physical position `p` into the
// staged int64 / double buffers (narrowed to the leaf's own width afterwards).
inline int64_t int_elem(const DrakenVector *dv, DrakenType t, uint32_t p) {
  switch (t) {
    case DRAKEN_INT64: return static_cast<const int64_t *>(dv->data)[p];
    case DRAKEN_UINT64: return static_cast<int64_t>(static_cast<const uint64_t *>(dv->data)[p]);
    case DRAKEN_INT32: return static_cast<const int32_t *>(dv->data)[p];
    case DRAKEN_UINT32: return static_cast<int64_t>(static_cast<const uint32_t *>(dv->data)[p]);
    case DRAKEN_INT16: return static_cast<const int16_t *>(dv->data)[p];
    case DRAKEN_UINT16: return static_cast<int64_t>(static_cast<const uint16_t *>(dv->data)[p]);
    case DRAKEN_INT8: return static_cast<const int8_t *>(dv->data)[p];
    default: return static_cast<int64_t>(static_cast<const uint8_t *>(dv->data)[p]);  // UINT8
  }
}

inline double float_elem(const DrakenVector *dv, DrakenType t, uint32_t p) {
  if (t == DRAKEN_FLOAT64) return static_cast<const double *>(dv->data)[p];
  return static_cast<const float *>(dv->data)[p];
}

// The ARRAY element staging buffers; one is filled, chosen by `kind`.
struct ElemStage {
  int kind = 0;  // 0 int, 1 float, 2 bool, 3 string
  std::vector<int64_t> i64;
  std::vector<double> f64;
  std::vector<uint8_t> b;
  std::vector<StrSlice> s;

  uint32_t size() const {
    switch (kind) {
      case 0: return static_cast<uint32_t>(i64.size());
      case 1: return static_cast<uint32_t>(f64.size());
      case 2: return static_cast<uint32_t>(b.size());
      default: return static_cast<uint32_t>(s.size());
    }
  }

  void push(const DrakenVector *dv, DrakenType t, const DrakenStringArena *arena, uint32_t p) {
    switch (kind) {
      case 0: i64.push_back(int_elem(dv, t, p)); break;
      case 1: f64.push_back(float_elem(dv, t, p)); break;
      case 2: b.push_back((static_cast<const uint8_t *>(dv->data)[p >> 3] >> (p & 7)) & 1); break;
      default: s.push_back(slice_of(arena, p)); break;
    }
  }
};

// Classify an ARRAY leaf type into the staging kind, annotating `ci` for the
// bool / string kinds. Throws for an unsupported leaf.
inline int array_elem_kind(DrakenType leaf, ColumnInput &ci, const char *what,
                           const std::string &name) {
  if (is_int_type(leaf)) return 0;
  if (leaf == DRAKEN_FLOAT32 || leaf == DRAKEN_FLOAT64) return 1;
  if (leaf == DRAKEN_BOOL) {
    ci.elem_type = PT_BOOLEAN;
    return 2;
  }
  if (is_string_leaf(leaf)) {
    ci.elem_type = PT_BYTE_ARRAY;
    ci.elem_is_utf8 = (leaf != DRAKEN_VARBINARY);
    return 3;
  }
  throw std::invalid_argument(std::string("write_parquet: unsupported ") + what + " " +
                              std::to_string(static_cast<int>(leaf)) + " for " + quoted(name) +
                              (std::string(what) == "nested ARRAY leaf type"
                                   ? " (supports int/uint/float/bool/string leaves)"
                                   : " (supports int/uint/float/bool/string elements)"));
}

// One column's share of one RowRange.
struct Seg {
  const VectorOwner *own;
  uint32_t start;
  uint32_t len;
};

// dst[j] = conv(src[selection[start + r]]), range after range.
template <class Src, class Dst, class Conv>
inline void gather(const std::vector<Seg> &segs, Dst *dst, Conv conv) {
  size_t j = 0;
  for (const Seg &sg : segs) {
    const Src *src = static_cast<const Src *>(sg.own->vec.data);
    const uint32_t *sel = sg.own->vec.selection + sg.start;
    for (uint32_t r = 0; r < sg.len; ++r) dst[j++] = conv(src[sel[r]]);
  }
}

// Fixed-width rows of `w` bytes, gathered into `dst`.
inline void gather_bytes(const std::vector<Seg> &segs, size_t w, uint8_t *dst) {
  size_t j = 0;
  for (const Seg &sg : segs) {
    const uint8_t *src = static_cast<const uint8_t *>(sg.own->vec.data);
    const uint32_t *sel = sg.own->vec.selection + sg.start;
    for (uint32_t r = 0; r < sg.len; ++r, ++j)
      std::memcpy(dst + j * w, src + static_cast<size_t>(sel[r]) * w, w);
  }
}

inline void gather_strings(const std::vector<Seg> &segs, StrSlice *dst) {
  size_t j = 0;
  for (const Seg &sg : segs) {
    const DrakenStringArena *arena = static_cast<const DrakenStringArena *>(sg.own->vec.data);
    const uint32_t *sel = sg.own->vec.selection + sg.start;
    for (uint32_t r = 0; r < sg.len; ++r) dst[j++] = slice_of(arena, sel[r]);
  }
}

inline bool row_valid(const Seg &sg, uint32_t local) {
  return sg.own->vec.validity == nullptr || bit_set(sg.own->vec.validity, local);
}

// The row group's validity (one bit per logical row): the source mask itself
// for one range from row 0, else rebuilt into `store`; null when every row is
// valid.
inline const uint8_t *range_validity(const std::vector<Seg> &segs, size_t nrows,
                                     std::vector<std::vector<uint8_t>> &store) {
  if (segs.size() == 1 && segs[0].start == 0) return segs[0].own->vec.validity;
  bool any = false;
  for (const Seg &sg : segs) any = any || sg.own->vec.validity != nullptr;
  if (!any) return nullptr;
  std::vector<uint8_t> mask((nrows + 7) / 8, 0);
  size_t j = 0;
  for (const Seg &sg : segs)
    for (uint32_t r = 0; r < sg.len; ++r, ++j)
      if (row_valid(sg, sg.start + r)) mask[j >> 3] |= static_cast<uint8_t>(1u << (j & 7));
  store.push_back(std::move(mask));
  return store.back().data();
}

inline bool same_logical(const LogicalType *a, const LogicalType *b) {
  if (a == nullptr || b == nullptr) return a == b;
  return *a == *b;
}

}  // namespace column_build_detail

// Build the ColumnInputs of one row group, the rows of `ranges` in order, into
// `out` (cleared first). `names` are the columns' schema names (utf-8); every
// range holds one owner per name, of the same types. `shred` carries a
// streaming file's VARIANT shredding across row groups; null for a one-shot
// write.
inline void build_column_inputs(const std::vector<std::string> &names,
                                const std::vector<RowRange> &ranges, const BuildOptions &opt,
                                VariantShredState *shred, BuiltColumns &out) {
  using namespace column_build_detail;
  out = BuiltColumns();
  const size_t ncols = names.size();
  if (ncols == 0) throw std::invalid_argument("write_parquet: morsel has no columns");
  if (ranges.empty()) throw std::invalid_argument("write_parquet: no row ranges to write");
  size_t nrows = 0;
  for (const RowRange &rr : ranges) {
    if (rr.columns.size() != ncols)
      throw std::invalid_argument("write_parquet: a row range has " +
                                  std::to_string(rr.columns.size()) + " columns, the schema " +
                                  std::to_string(ncols));
    for (size_t i = 0; i < ncols; ++i)
      if (static_cast<uint64_t>(rr.start) + rr.length > rr.columns[i]->vec.length)
        throw std::invalid_argument("write_parquet: row range [" + std::to_string(rr.start) +
                                    ", " + std::to_string(rr.start + uint64_t{rr.length}) +
                                    ") is past the end of column " + quoted(names[i]) + " (" +
                                    std::to_string(rr.columns[i]->vec.length) + " rows)");
    nrows += rr.length;
  }
  out.cols.reserve(ncols);
  size_t variant_k = 0;
  std::vector<Seg> segs;

  for (size_t i = 0; i < ncols; ++i) {
    const std::string &name = names[i];
    // This column's rows: one Seg per non-empty range (the first range when
    // every one is empty, so the column still has a type).
    segs.clear();
    for (const RowRange &rr : ranges)
      if (rr.length > 0) segs.push_back(Seg{rr.columns[i], rr.start, rr.length});
    if (segs.empty()) segs.push_back(Seg{ranges[0].columns[i], ranges[0].start, 0});
    const VectorOwner *own = segs[0].own;
    const DrakenVector *dv = &own->vec;
    const DrakenType t = dv->type;
    const LogicalType *lt = own->logical_type;
    for (const Seg &sg : segs)
      if (sg.own->vec.type != t || !same_logical(sg.own->logical_type, lt))
        throw std::invalid_argument("write_parquet: column " + quoted(name) +
                                    " changes type between the row ranges of one row group");

    ColumnInput ci;
    ci.name = name;
    ci.validity = range_validity(segs, nrows, out.null_store);

    // Draken logical descriptor for kinds parquet CANNOT express: IPV4 is
    // DRAKEN_UINT32 plus a descriptor the DrakenVector does not carry, so
    // without this side channel it would read back as a bare unsigned integer.
    // See ColumnInput::draken_logical_kind for the wire format.
    if (lt != nullptr && lt->kind == LogicalKind::IPV4)
      ci.draken_logical_kind = static_cast<int>(LogicalKind::IPV4);

    if (t == DRAKEN_VARIANT) {
      // Written as its shredded group, one ColumnInput per leaf
      // (docs/parquet_variant_design.md §5.4). The shredding is learnt from the
      // file's first row group and kept for the rest of the file.
      if (opt.has_sorted_by && name == opt.sorted_by)
        throw std::invalid_argument("write_parquet: sorted_by names column " + quoted(name) +
                                    ", a VARIANT, which has no order");
      if (opt.bloom_by_name && opt.bloom_names.count(name))
        throw std::invalid_argument("write_parquet: bloom_filters names column " + quoted(name) +
                                    ", a VARIANT, which is written without a bloom filter");
      if (opt.alp_by_name) {
        for (const std::string &a : opt.alp_requested)
          if (a == name)
            throw std::invalid_argument("write_parquet: alp names column " + quoted(name) +
                                        ", which is not FLOAT32/FLOAT64");
      }
      std::vector<StrSlice> docs(nrows);
      gather_strings(segs, docs.data());
      out.str_store.push_back(std::move(docs));
      const StrSlice *doc_ptr = out.str_store.back().data();
      rugo::variant::ShredType st;
      if (shred != nullptr && shred->known) {
        if (variant_k >= shred->shred.size())
          throw std::invalid_argument("write_parquet: column " + quoted(name) +
                                      " is a VARIANT, and the first row group has fewer");
        st = shred->shred[variant_k];
      } else {
        size_t sample = nrows;
        if (opt.variant_sample_rows > 0 && opt.variant_sample_rows < nrows)
          sample = opt.variant_sample_rows;
        st = infer_variant(doc_ptr, ci.validity, sample);
        if (shred != nullptr) shred->shred.push_back(st);
      }
      ++variant_k;
      out.variants.push_back(std::make_shared<VariantColumn>(ci.name, st));
      const size_t first_leaf = out.cols.size();
      out.variants.back()->append(doc_ptr, ci.validity, nrows, opt.use_dict, out.cols);
      for (size_t j = first_leaf; j < out.cols.size(); ++j) {
        out.owners.push_back(i);
        out.kinds.push_back(ColumnKind{});
      }
      continue;
    }

    // PRESERVE only for a row group that is one range: each morsel has its own
    // dictionary. Its codes are that range's selection.
    bool did_preserve = false;
    const uint32_t dict_n = dv->data_length;
    const bool dict_shape = opt.use_dict && segs.size() == 1 && dict_n >= 1 &&
                            dict_n < static_cast<uint32_t>(nrows);
    const uint32_t *sel = dv->selection + segs[0].start;  // the PRESERVE codes
    auto same = [](auto x) { return x; };

    if (t == DRAKEN_INT64) {
      const int64_t *src = static_cast<const int64_t *>(dv->data);
      std::vector<int64_t> buf;
      if (dict_shape) {
        buf.assign(src, src + dict_n);
        did_preserve = true;
      } else {
        buf.resize(nrows);
        gather<int64_t>(segs, buf.data(), same);
        ci.dict_enabled = opt.use_dict;
      }
      out.i64_store.push_back(std::move(buf));
      ci.type = PT_INT64;
      ci.i64 = out.i64_store.back().data();

    } else if (t == DRAKEN_INT8 || t == DRAKEN_INT16 || t == DRAKEN_INT32) {
      // Parquet's narrowest integer physical type is INT32, so int8/int16
      // sign-extend into it and carry an INTEGER(8|16, isSigned=true)
      // annotation to record the declared width.
      std::vector<int32_t> buf;
      if (dict_shape) {
        buf.resize(dict_n);
        for (uint32_t j = 0; j < dict_n; ++j)
          buf[j] = t == DRAKEN_INT32   ? static_cast<const int32_t *>(dv->data)[j]
                   : t == DRAKEN_INT16 ? static_cast<const int16_t *>(dv->data)[j]
                                       : static_cast<const int8_t *>(dv->data)[j];
      } else {
        buf.resize(nrows);
        auto widen = [](auto x) { return static_cast<int32_t>(x); };
        if (t == DRAKEN_INT32)
          gather<int32_t>(segs, buf.data(), widen);
        else if (t == DRAKEN_INT16)
          gather<int16_t>(segs, buf.data(), widen);
        else
          gather<int8_t>(segs, buf.data(), widen);
      }
      if (dict_shape)
        did_preserve = true;
      else
        ci.dict_enabled = opt.use_dict;
      out.i32_store.push_back(std::move(buf));
      ci.type = PT_INT32;
      ci.i32 = out.i32_store.back().data();
      if (t == DRAKEN_INT8)
        ci.int_bit_width = 8;
      else if (t == DRAKEN_INT16)
        ci.int_bit_width = 16;

    } else if (t == DRAKEN_UINT8 || t == DRAKEN_UINT16 || t == DRAKEN_UINT32) {
      // uint8/16/32 fit physical INT32 as a lossless bit reinterpret; the
      // INTEGER(width, isSigned=false) annotation tells a reader to read it back
      // unsigned (so a uint32 >= 2**31 lands in a negative int32 slot).
      std::vector<int32_t> buf;
      if (dict_shape) {
        buf.resize(dict_n);
        for (uint32_t j = 0; j < dict_n; ++j)
          buf[j] = t == DRAKEN_UINT32
                       ? static_cast<int32_t>(static_cast<const uint32_t *>(dv->data)[j])
                   : t == DRAKEN_UINT16
                       ? static_cast<int32_t>(static_cast<const uint16_t *>(dv->data)[j])
                       : static_cast<int32_t>(static_cast<const uint8_t *>(dv->data)[j]);
      } else {
        buf.resize(nrows);
        auto reinterpret = [](auto x) { return static_cast<int32_t>(x); };
        if (t == DRAKEN_UINT32)
          gather<uint32_t>(segs, buf.data(), reinterpret);
        else if (t == DRAKEN_UINT16)
          gather<uint16_t>(segs, buf.data(), reinterpret);
        else
          gather<uint8_t>(segs, buf.data(), reinterpret);
      }
      if (dict_shape)
        did_preserve = true;
      else
        ci.dict_enabled = opt.use_dict;
      out.i32_store.push_back(std::move(buf));
      ci.type = PT_INT32;
      ci.i32 = out.i32_store.back().data();
      ci.is_unsigned = true;
      ci.int_bit_width = (t == DRAKEN_UINT8) ? 8 : (t == DRAKEN_UINT16) ? 16 : 32;

    } else if (t == DRAKEN_UINT64) {
      // uint64 needs the full INT64 slot; INTEGER(64, isSigned=false) makes a
      // value > INT64_MAX reinterpreted rather than truncated.
      auto reinterpret = [](uint64_t x) { return static_cast<int64_t>(x); };
      std::vector<int64_t> buf;
      if (dict_shape) {
        const uint64_t *src = static_cast<const uint64_t *>(dv->data);
        buf.resize(dict_n);
        for (uint32_t j = 0; j < dict_n; ++j) buf[j] = reinterpret(src[j]);
      } else {
        buf.resize(nrows);
        gather<uint64_t>(segs, buf.data(), reinterpret);
      }
      if (dict_shape)
        did_preserve = true;
      else
        ci.dict_enabled = opt.use_dict;
      out.i64_store.push_back(std::move(buf));
      ci.type = PT_INT64;
      ci.i64 = out.i64_store.back().data();
      ci.is_unsigned = true;
      ci.int_bit_width = 64;

    } else if (t == DRAKEN_FLOAT64) {
      const double *src = static_cast<const double *>(dv->data);
      std::vector<double> buf;
      if (dict_shape) {
        buf.assign(src, src + dict_n);
        did_preserve = true;
      } else {
        buf.resize(nrows);
        gather<double>(segs, buf.data(), same);
        ci.dict_enabled = opt.use_dict;
      }
      out.f64_store.push_back(std::move(buf));
      ci.type = PT_DOUBLE;
      ci.f64 = out.f64_store.back().data();

    } else if (t == DRAKEN_BOOL) {
      std::vector<uint8_t> buf(nrows);
      size_t j = 0;
      for (const Seg &sg : segs) {
        const uint8_t *src = static_cast<const uint8_t *>(sg.own->vec.data);  // bit-packed, LSB-first
        const uint32_t *ssel = sg.own->vec.selection + sg.start;
        for (uint32_t r = 0; r < sg.len; ++r, ++j) buf[j] = (src[ssel[r] >> 3] >> (ssel[r] & 7)) & 1;
      }
      out.bool_store.push_back(std::move(buf));
      ci.type = PT_BOOLEAN;
      ci.boolean = out.bool_store.back().data();

    } else if (t == DRAKEN_VARCHAR || t == DRAKEN_NVARCHAR || t == DRAKEN_VARBINARY) {
      std::vector<StrSlice> buf;
      if (dict_shape) {
        const DrakenStringArena *arena = static_cast<const DrakenStringArena *>(dv->data);
        buf.resize(dict_n);
        for (uint32_t j = 0; j < dict_n; ++j) buf[j] = slice_of(arena, j);
        did_preserve = true;
      } else {
        buf.resize(nrows);
        gather_strings(segs, buf.data());
        ci.dict_enabled = opt.use_dict;
      }
      out.str_store.push_back(std::move(buf));
      ci.type = PT_BYTE_ARRAY;
      ci.is_utf8 = (t != DRAKEN_VARBINARY);  // VARCHAR/NVARCHAR -> UTF8
      ci.strs = out.str_store.back().data();

    } else if (t == DRAKEN_FLOAT32) {
      // Written as parquet FLOAT, at its own width.
      const float *src = static_cast<const float *>(dv->data);
      std::vector<float> buf;
      if (dict_shape) {
        buf.assign(src, src + dict_n);
        did_preserve = true;
      } else {
        buf.resize(nrows);
        gather<float>(segs, buf.data(), same);
        ci.dict_enabled = opt.use_dict;
      }
      out.f32_store.push_back(std::move(buf));
      ci.type = PT_FLOAT;
      ci.f32 = out.f32_store.back().data();

    } else if (t == DRAKEN_TIME32 || t == DRAKEN_TIME64) {
      if (lt == nullptr)
        throw std::invalid_argument("write_parquet: TIME column " + quoted(name) +
                                    " missing logical-type unit");
      ci.logical = LK_TIME;
      if (t == DRAKEN_TIME32) {
        // parquet TIME(INT32) is MILLIS only; seconds -> millis.
        const int32_t mul = (lt->unit == TimestampUnit::SECONDS) ? 1000 : 1;
        ci.ts_unit = TU_MILLIS;
        std::vector<int32_t> buf(nrows);
        gather<int32_t>(segs, buf.data(), [mul](int32_t x) { return x * mul; });
        out.i32_store.push_back(std::move(buf));
        ci.type = PT_INT32;
        ci.i32 = out.i32_store.back().data();
      } else {
        ci.ts_unit = (lt->unit == TimestampUnit::NANOSECONDS) ? TU_NANOS : TU_MICROS;
        std::vector<int64_t> buf(nrows);
        gather<int64_t>(segs, buf.data(), same);
        out.i64_store.push_back(std::move(buf));
        ci.type = PT_INT64;
        ci.i64 = out.i64_store.back().data();
      }

    } else if (t == DRAKEN_INTERVAL) {
      // draken slot = [int64 months][int64 us]; parquet INTERVAL = FLBA(12) of 3
      // LE uint32 (months, days, millis). Sub-ms is dropped. A negative interval,
      // or more than 4294967295 months, has no representation: refused.
      std::vector<uint8_t> buf(nrows * 12);
      size_t j = 0;
      for (const Seg &sg : segs)
      for (uint32_t r = 0; r < sg.len; ++r, ++j) {
        const int64_t *src = static_cast<const int64_t *>(sg.own->vec.data);
        const uint32_t p = sg.own->vec.selection[sg.start + r];
        const int64_t months = src[2 * static_cast<size_t>(p)];
        const int64_t us = src[2 * static_cast<size_t>(p) + 1];
        if (((months >> 32) != 0 || us < 0) && row_valid(sg, sg.start + r))
          throw std::invalid_argument(
              "write_parquet: INTERVAL column " + quoted(name) +
              " has a value parquet cannot hold at row " + std::to_string(j) +
              "; parquet INTERVAL stores months, days and milliseconds as unsigned 32-bit "
              "numbers, so a negative interval or more than 4294967295 months is refused");
        const int64_t days = floordiv_pos(us, 86400000000LL);
        const int64_t millis = floordiv_pos(us - days * 86400000000LL, 1000);
        put_u32le(buf.data(), j * 12, static_cast<uint32_t>(months));
        put_u32le(buf.data(), j * 12 + 4, static_cast<uint32_t>(days));
        put_u32le(buf.data(), j * 12 + 8, static_cast<uint32_t>(millis));
      }
      out.dec_store.push_back(std::move(buf));
      ci.type = PT_FLBA;
      ci.logical = LK_INTERVAL;
      ci.dec_width = 12;
      ci.dec_raw = out.dec_store.back().data();

    } else if (t == DRAKEN_DATE32) {
      const int32_t *src = static_cast<const int32_t *>(dv->data);
      std::vector<int32_t> buf;
      if (dict_shape) {
        buf.assign(src, src + dict_n);
        did_preserve = true;
      } else {
        buf.resize(nrows);
        gather<int32_t>(segs, buf.data(), same);
        ci.dict_enabled = opt.use_dict;
      }
      out.i32_store.push_back(std::move(buf));
      ci.type = PT_INT32;
      ci.logical = LK_DATE;
      ci.i32 = out.i32_store.back().data();

    } else if (t == DRAKEN_TIMESTAMP64) {
      // Stored int64 is in the descriptor's unit. us/ms/ns map to the matching
      // parquet TimeUnit (lossless); seconds convert to micros.
      if (lt == nullptr)
        throw std::invalid_argument("write_parquet: TIMESTAMP column " + quoted(name) +
                                    " missing logical-type descriptor (unit)");
      int64_t mul = 1;
      switch (lt->unit) {
        case TimestampUnit::MICROSECONDS: ci.ts_unit = TU_MICROS; break;
        case TimestampUnit::MILLISECONDS: ci.ts_unit = TU_MILLIS; break;
        case TimestampUnit::NANOSECONDS: ci.ts_unit = TU_NANOS; break;
        case TimestampUnit::SECONDS:
          ci.ts_unit = TU_MICROS;
          mul = 1000000;
          break;
      }
      std::vector<int64_t> buf;
      if (dict_shape) {
        const int64_t *src = static_cast<const int64_t *>(dv->data);
        buf.resize(dict_n);
        for (uint32_t j = 0; j < dict_n; ++j) buf[j] = src[j] * mul;
      } else {
        buf.resize(nrows);
        gather<int64_t>(segs, buf.data(), [mul](int64_t x) { return x * mul; });
      }
      if (dict_shape)
        did_preserve = true;
      else
        ci.dict_enabled = opt.use_dict;
      out.i64_store.push_back(std::move(buf));
      ci.type = PT_INT64;
      ci.logical = LK_TIMESTAMP;
      ci.i64 = out.i64_store.back().data();

    } else if (t == DRAKEN_DECIMAL || t == DRAKEN_DECIMAL128) {
      if (lt == nullptr || lt->kind != LogicalKind::DECIMAL)
        throw std::invalid_argument("write_parquet: DECIMAL column " + quoted(name) +
                                    " missing logical-type descriptor (scale/precision)");
      const size_t w = (t == DRAKEN_DECIMAL) ? 8 : 16;
      const uint8_t *src = static_cast<const uint8_t *>(dv->data);
      std::vector<uint8_t> buf;
      if (dict_shape) {
        buf.resize(static_cast<size_t>(dict_n) * w);
        std::memcpy(buf.data(), src, static_cast<size_t>(dict_n) * w);
        did_preserve = true;
      } else {
        buf.resize(nrows * w);
        gather_bytes(segs, w, buf.data());
        ci.dict_enabled = opt.use_dict;
      }
      out.dec_store.push_back(std::move(buf));
      ci.type = PT_FLBA;
      ci.logical = LK_DECIMAL;
      ci.dec_width = static_cast<int>(w);
      ci.dec_scale = lt->scale;
      ci.dec_precision = lt->precision;
      ci.dec_raw = out.dec_store.back().data();

    } else if (t == DRAKEN_UUID) {
      // FLBA(16) annotated UUID: the 16 bytes verbatim (network order is the
      // storage order on both sides — docs/UUID_TYPE_DESIGN.md).
      std::vector<uint8_t> buf(nrows * 16);
      gather_bytes(segs, 16, buf.data());
      out.dec_store.push_back(std::move(buf));
      ci.type = PT_FLBA;
      ci.logical = LK_UUID;
      ci.dec_width = 16;
      ci.dec_raw = out.dec_store.back().data();

    } else if (t == DRAKEN_NULL) {
      // Typeless all-null column: INT32 with an all-null validity mask (no
      // values written). The INT32 buffer is never read.
      out.null_store.push_back(std::vector<uint8_t>((nrows + 7) / 8, 0));
      out.i32_store.push_back(std::vector<int32_t>(nrows, 0));
      ci.type = PT_INT32;
      ci.validity = out.null_store.back().data();  // override: all-null
      ci.i32 = out.i32_store.back().data();

    } else if (t == DRAKEN_ARRAY) {
      // LIST: 3-level parquet encoding. data = int32 offsets[len+1]. def: 0=null
      // list, 1=empty, 2=null elem, 3=present; rep: 0=new row, 1=continuation.
      // Each range reads its own offsets and child; a range whose lists are all
      // null or empty may have no child.
      std::vector<uint8_t> rep_v, def_v;
      std::vector<uint32_t> row_lvl_off, row_elem_off;
      ElemStage stage;
      DrakenType leaf_draken_t;

      const VectorOwner *typed_child = nullptr;  // the first range's child, for the leaf type
      for (const Seg &sg : segs)
        if (sg.own->child_owner) {
          typed_child = sg.own->child_owner.get();
          break;
        }
      for (const Seg &sg : segs) {
        const VectorOwner *c = sg.own->child_owner.get();
        if (c != nullptr && (c->vec.type != typed_child->vec.type ||
                             !same_logical(c->logical_type, typed_child->logical_type)))
          throw std::invalid_argument("write_parquet: column " + quoted(name) +
                                      " changes element type between the row ranges of one row group");
      }
      auto no_child = [&name]() {
        return std::invalid_argument("write_parquet: ARRAY column " + quoted(name) +
                                     " has a list with elements but no element vector");
      };

      if (typed_child == nullptr) {
        // Zero elements anywhere in this column (every row's list is null or
        // empty): no element is ever written, so the leaf physical type is
        // arbitrary -- INT32, as for the DRAKEN_NULL column above.
        stage.kind = 0;
        leaf_draken_t = DRAKEN_INT32;
        for (const Seg &sg : segs)
          for (uint32_t r = 0; r < sg.len; ++r) {
            row_lvl_off.push_back(static_cast<uint32_t>(rep_v.size()));
            row_elem_off.push_back(stage.size());
            rep_v.push_back(0);
            def_v.push_back(row_valid(sg, sg.start + r) ? 1 : 0);
          }
        row_lvl_off.push_back(static_cast<uint32_t>(rep_v.size()));
        row_elem_off.push_back(stage.size());
      } else if (typed_child->vec.type == DRAKEN_ARRAY) {
        // depth-2 nested list: list<list<scalar>>, all-nullable (max_rep=2,
        // max_def=5); rep/def per the Dremel scheme the reader inverts.
        const VectorOwner *typed_leaf = typed_child->child_owner.get();
        if (typed_leaf == nullptr)
          throw std::invalid_argument("write_parquet: nested ARRAY column " + quoted(name) +
                                      " has no leaf vector");
        const DrakenType leaf_t = typed_leaf->vec.type;
        ci.array_depth = 2;
        leaf_draken_t = leaf_t;
        stage.kind = array_elem_kind(leaf_t, ci, "nested ARRAY leaf type", name);

        for (const Seg &sg : segs) {
          const int32_t *offs = static_cast<const int32_t *>(sg.own->vec.data);
          const VectorOwner *mid_own = sg.own->child_owner.get();
          const VectorOwner *leaf_own = mid_own != nullptr ? mid_own->child_owner.get() : nullptr;
          if (mid_own != nullptr && leaf_own == nullptr)
            throw std::invalid_argument("write_parquet: nested ARRAY column " + quoted(name) +
                                        " has no leaf vector");
          if (leaf_own != nullptr && (leaf_own->vec.type != leaf_t ||
                                      !same_logical(leaf_own->logical_type, typed_leaf->logical_type)))
            throw std::invalid_argument("write_parquet: column " + quoted(name) +
                                        " changes element type between the row ranges of one row group");
          const DrakenVector *mid_dv = mid_own != nullptr ? &mid_own->vec : nullptr;
          const DrakenVector *leaf_dv = leaf_own != nullptr ? &leaf_own->vec : nullptr;
          const DrakenStringArena *leaf_arena =
              stage.kind == 3 && leaf_dv != nullptr
                  ? static_cast<const DrakenStringArena *>(leaf_dv->data)
                  : nullptr;
          for (uint32_t r = 0; r < sg.len; ++r) {
            row_lvl_off.push_back(static_cast<uint32_t>(rep_v.size()));
            row_elem_off.push_back(stage.size());
            const uint32_t p = sg.own->vec.selection[sg.start + r];
            if (!row_valid(sg, sg.start + r)) {
              rep_v.push_back(0); def_v.push_back(0);  // null outer list
              continue;
            }
            const int32_t mstart = offs[p], mend = offs[p + 1];
            if (mstart == mend) {
              rep_v.push_back(0); def_v.push_back(1);  // empty outer list
              continue;
            }
            if (mid_dv == nullptr) throw no_child();
            const int32_t *offs_mid = static_cast<const int32_t *>(mid_dv->data);
            bool first_in_record = true;
            for (int32_t mi = mstart; mi < mend; ++mi) {
              uint8_t rlev = first_in_record ? 0 : 1;
              if (mid_dv->validity != nullptr && !bit_set(mid_dv->validity, static_cast<size_t>(mi))) {
                rep_v.push_back(rlev); def_v.push_back(2);  // null middle list
                first_in_record = false;
                continue;
              }
              const uint32_t mp = mid_dv->selection[mi];
              const int32_t lstart = offs_mid[mp], lend = offs_mid[mp + 1];
              if (lstart == lend) {
                rep_v.push_back(rlev); def_v.push_back(3);  // empty middle list
                first_in_record = false;
                continue;
              }
              bool first_in_mid = true;
              for (int32_t li = lstart; li < lend; ++li) {
                rlev = first_in_record ? 0 : (first_in_mid ? 1 : 2);
                rep_v.push_back(rlev);
                if (leaf_dv->validity != nullptr && !bit_set(leaf_dv->validity, static_cast<size_t>(li))) {
                  def_v.push_back(4);  // null leaf element
                  first_in_record = false;
                  first_in_mid = false;
                  continue;
                }
                def_v.push_back(5);  // present leaf element
                stage.push(leaf_dv, leaf_t, leaf_arena, leaf_dv->selection[li]);
                first_in_record = false;
                first_in_mid = false;
              }
            }
          }
        }
        // Sentinel: row_lvl_off[nrows]/row_elem_off[nrows] close the last row.
        row_lvl_off.push_back(static_cast<uint32_t>(rep_v.size()));
        row_elem_off.push_back(stage.size());
      } else {
        const DrakenType ct = typed_child->vec.type;
        leaf_draken_t = ct;
        stage.kind = array_elem_kind(ct, ci, "ARRAY element type", name);
        for (const Seg &sg : segs) {
          const int32_t *offs = static_cast<const int32_t *>(sg.own->vec.data);
          const VectorOwner *child_own = sg.own->child_owner.get();
          const DrakenVector *cdv = child_own != nullptr ? &child_own->vec : nullptr;
          const DrakenStringArena *child_arena =
              stage.kind == 3 && cdv != nullptr ? static_cast<const DrakenStringArena *>(cdv->data)
                                                : nullptr;
          for (uint32_t r = 0; r < sg.len; ++r) {
            row_lvl_off.push_back(static_cast<uint32_t>(rep_v.size()));
            row_elem_off.push_back(stage.size());
            const uint32_t p = sg.own->vec.selection[sg.start + r];
            if (!row_valid(sg, sg.start + r)) {
              rep_v.push_back(0); def_v.push_back(0);  // null list
              continue;
            }
            const int32_t a_start = offs[p], a_end = offs[p + 1];
            if (a_start == a_end) {
              rep_v.push_back(0); def_v.push_back(1);  // empty list
              continue;
            }
            if (cdv == nullptr) throw no_child();
            for (int32_t k = a_start; k < a_end; ++k) {
              rep_v.push_back(k == a_start ? 0 : 1);
              if (cdv->validity != nullptr && !bit_set(cdv->validity, static_cast<size_t>(k))) {
                def_v.push_back(2);  // null element
                continue;
              }
              def_v.push_back(3);  // present element
              stage.push(cdv, ct, child_arena, cdv->selection[k]);
            }
          }
        }
        row_lvl_off.push_back(static_cast<uint32_t>(rep_v.size()));
        row_elem_off.push_back(stage.size());
      }

      ci.num_levels = def_v.size();
      out.level_store.push_back(std::move(rep_v));
      ci.rep_levels = out.level_store.back().data();
      out.level_store.push_back(std::move(def_v));
      ci.def_levels = out.level_store.back().data();
      out.row_offset_store.push_back(std::move(row_lvl_off));
      ci.row_level_offsets = out.row_offset_store.back().data();
      out.row_offset_store.push_back(std::move(row_elem_off));
      ci.row_element_offsets = out.row_offset_store.back().data();
      ci.is_array = true;
      ci.type = PT_BYTE_ARRAY;  // placeholder; element type drives output

      if (stage.kind == 0) {
        // The leaf is stored at the narrowest physical type that holds its
        // DECLARED width, with an INTEGER(bitWidth, isSigned) annotation where
        // the physical type does not already say it.
        if (leaf_draken_t == DRAKEN_INT8 || leaf_draken_t == DRAKEN_INT16 ||
            leaf_draken_t == DRAKEN_INT32 || leaf_draken_t == DRAKEN_UINT8 ||
            leaf_draken_t == DRAKEN_UINT16 || leaf_draken_t == DRAKEN_UINT32) {
          // The low 32 bits of the staged int64 ARE the int32 slot (negative for
          // an unsigned value at or above 2**31: the on-wire convention).
          std::vector<int32_t> narrow(stage.i64.size());
          for (size_t j = 0; j < narrow.size(); ++j) narrow[j] = static_cast<int32_t>(stage.i64[j]);
          out.i32_store.push_back(std::move(narrow));
          ci.elem_type = PT_INT32;
          ci.i32 = out.i32_store.back().data();
          ci.num_elements = out.i32_store.back().size();
        } else {
          out.i64_store.push_back(std::move(stage.i64));
          ci.i64 = out.i64_store.back().data();
          ci.elem_type = PT_INT64;
          ci.num_elements = out.i64_store.back().size();
        }
        switch (leaf_draken_t) {
          case DRAKEN_INT8: ci.int_bit_width = 8; break;
          case DRAKEN_INT16: ci.int_bit_width = 16; break;
          case DRAKEN_UINT8: ci.is_unsigned = true; ci.int_bit_width = 8; break;
          case DRAKEN_UINT16: ci.is_unsigned = true; ci.int_bit_width = 16; break;
          case DRAKEN_UINT32: ci.is_unsigned = true; ci.int_bit_width = 32; break;
          case DRAKEN_UINT64: ci.is_unsigned = true; ci.int_bit_width = 64; break;
          default: break;  // INT32 / INT64 stay bare
        }
      } else if (stage.kind == 1) {
        if (leaf_draken_t == DRAKEN_FLOAT32) {
          std::vector<float> narrow(stage.f64.size());
          for (size_t j = 0; j < narrow.size(); ++j) narrow[j] = static_cast<float>(stage.f64[j]);
          out.f32_store.push_back(std::move(narrow));
          ci.elem_type = PT_FLOAT;
          ci.f32 = out.f32_store.back().data();
          ci.num_elements = out.f32_store.back().size();
        } else {
          out.f64_store.push_back(std::move(stage.f64));
          ci.f64 = out.f64_store.back().data();
          ci.elem_type = PT_DOUBLE;
          ci.num_elements = out.f64_store.back().size();
        }
      } else if (stage.kind == 2) {
        out.bool_store.push_back(std::move(stage.b));
        ci.boolean = out.bool_store.back().data();
        ci.num_elements = out.bool_store.back().size();
      } else {
        out.str_store.push_back(std::move(stage.s));
        ci.strs = out.str_store.back().data();
        ci.num_elements = out.str_store.back().size();
      }

    } else if (t == DRAKEN_VECTOR_FP16) {
      // Parquet FINITE_VECTOR(dimension) over a REQUIRED FLBA(2) FLOAT16 element
      // (docs/RAG_EMBEDDING_COLUMN_DESIGN.md §4.1). Half bits copied verbatim. A
      // null row is a null vector (def 0); every other row is `dimension` present
      // elements (def 2), which the spec requires finite. With vectors_as_lists the
      // same rows go out as a LIST of REQUIRED FLOAT, each half widened exactly.
      if (lt == nullptr || lt->kind != LogicalKind::VECTOR)
        throw std::invalid_argument("write_parquet: VECTOR_FP16 column " + quoted(name) +
                                    " missing logical-type descriptor (dimension)");
      const uint32_t dim = lt->dimension;
      std::vector<uint8_t> rep_v, def_v, elems;
      std::vector<uint32_t> row_lvl_off, row_elem_off;
      size_t j = 0;
      for (const Seg &sg : segs)
      for (uint32_t r = 0; r < sg.len; ++r, ++j) {
        row_lvl_off.push_back(static_cast<uint32_t>(rep_v.size()));
        row_elem_off.push_back(static_cast<uint32_t>(elems.size() / 2));
        const uint16_t *fp16 = static_cast<const uint16_t *>(sg.own->vec.data);
        const uint32_t p = sg.own->vec.selection[sg.start + r];
        if (!row_valid(sg, sg.start + r)) {
          rep_v.push_back(0); def_v.push_back(0);  // null vector
          continue;
        }
        const uint16_t *row = fp16 + static_cast<size_t>(p) * dim;
        for (uint32_t k = 0; k < dim; ++k) {
          if ((row[k] & 0x7C00) == 0x7C00)
            throw std::invalid_argument("write_parquet: VECTOR_FP16 column " + quoted(name) +
                                        " row " + std::to_string(j) +
                                        " holds a NaN or infinite element; a parquet "
                                        "FINITE_VECTOR must be finite");
          rep_v.push_back(k == 0 ? 0 : 1);
          def_v.push_back(2);  // present element
        }
        const size_t at = elems.size();
        elems.resize(at + static_cast<size_t>(dim) * 2);
        std::memcpy(elems.data() + at, row, static_cast<size_t>(dim) * 2);
      }
      row_lvl_off.push_back(static_cast<uint32_t>(rep_v.size()));
      row_elem_off.push_back(static_cast<uint32_t>(elems.size() / 2));

      ci.num_levels = def_v.size();
      out.level_store.push_back(std::move(rep_v));
      ci.rep_levels = out.level_store.back().data();
      out.level_store.push_back(std::move(def_v));
      ci.def_levels = out.level_store.back().data();
      out.row_offset_store.push_back(std::move(row_lvl_off));
      ci.row_level_offsets = out.row_offset_store.back().data();
      out.row_offset_store.push_back(std::move(row_elem_off));
      ci.row_element_offsets = out.row_offset_store.back().data();
      ci.is_array = true;
      ci.vector_dim = static_cast<int32_t>(dim);
      if (opt.vectors_as_lists) {
        std::vector<float> wide(elems.size() / 2);
        rugo::halves_to_floats(reinterpret_cast<const uint16_t *>(elems.data()), wide.size(), wide.data());
        ci.vector_as_list = true;
        ci.type = PT_FLOAT;
        ci.elem_type = PT_FLOAT;
        ci.num_elements = wide.size();
        out.f32_store.push_back(std::move(wide));
        ci.f32 = out.f32_store.back().data();
      } else {
        ci.type = PT_FLBA;
        ci.elem_type = PT_FLBA;
        ci.dec_width = 2;
        ci.logical = LK_FLOAT16;
        ci.num_elements = elems.size() / 2;
        out.dec_store.push_back(std::move(elems));
        ci.dec_raw = out.dec_store.back().data();
      }

    } else {
      throw std::invalid_argument(
          "write_parquet: unsupported column type " + std::to_string(static_cast<int>(t)) +
          " for column " + quoted(name) +
          " (supports INT8/16/32/64, UINT8/16/32/64, FLOAT32/64, BOOL, VARCHAR/NVARCHAR/"
          "VARBINARY/VARIANT, DATE32, TIME32/64, TIMESTAMP64, INTERVAL, "
          "DECIMAL/DECIMAL128, UUID, ARRAY of those, NULL, VECTOR_FP16)");
    }

    // PRESERVE path: the per-row dict codes (= the vector's selection) and the
    // dictionary entry count. The typed buffer above holds dict_n values.
    if (did_preserve) {
      out.codes_store.push_back(std::vector<uint32_t>(sel, sel + nrows));  // segs[0] is all nrows
      ci.codes = out.codes_store.back().data();
      ci.dict_count = dict_n;
    }

    if (bloom_eligible(t)) {
      if (opt.bloom_all)
        ci.bloom = true;
      else if (opt.bloom_by_name)
        ci.bloom = opt.bloom_names.count(name) > 0;
    }

    // ALP: FLOAT/DOUBLE data pages (scalar or ARRAY leaf).
    bool alp_named = false;
    if (opt.alp_by_name)
      for (const std::string &a : opt.alp_requested)
        if (a == name) alp_named = true;
    if (opt.alp_all || alp_named) {
      if (ci.type == PT_FLOAT || ci.type == PT_DOUBLE ||
          (ci.is_array && (ci.elem_type == PT_FLOAT || ci.elem_type == PT_DOUBLE)))
        ci.alp = true;
      else if (opt.alp_by_name)
        throw std::invalid_argument("write_parquet: alp names column " + quoted(name) +
                                    ", which is not FLOAT32/FLOAT64");
    }

    if (opt.has_sorted_by && name == opt.sorted_by) {
      ci.sorted_hint = true;
      ci.sorted_descending = opt.sorted_descending;
      ci.sorted_nulls_first = !opt.sorted_descending;
    }

    ColumnKind kind;
    kind.has = true;
    kind.type = static_cast<int>(ci.type);
    kind.is_utf8 = ci.is_utf8;
    kind.logical = static_cast<int>(ci.logical);
    kind.is_unsigned = ci.is_unsigned;
    out.kinds.push_back(kind);
    out.owners.push_back(i);
    out.cols.push_back(std::move(ci));
  }

  for (const std::string &a : opt.alp_requested) {
    bool found = false;
    for (const std::string &n : names)
      if (n == a) found = true;
    if (!found)
      throw std::invalid_argument("write_parquet: alp names column " + quoted(a) +
                                  ", which is not in the morsel");
  }
  if (shred != nullptr) shred->known = true;
}

}  // namespace rugo_pq_write
