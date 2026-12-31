# Cython extern declarations for the rugo parquet writer core
# (_parquet_writer.hpp). Header-only, namespace rugo_pq_write.

from libc.stdint cimport uint8_t, uint32_t, int32_t, int64_t
from libc.stddef cimport size_t
from libcpp.pair cimport pair
from libcpp.string cimport string
from libcpp.unordered_set cimport unordered_set
from libcpp.vector cimport vector

cdef extern from "_parquet_writer.hpp" namespace "rugo_pq_write":

    cdef enum PType:
        PT_BOOLEAN
        PT_INT32
        PT_INT64
        PT_FLOAT
        PT_DOUBLE
        PT_BYTE_ARRAY
        PT_FLBA

    cdef enum LogicalKindPq:
        LK_NONE
        LK_DATE
        LK_TIMESTAMP
        LK_DECIMAL
        LK_TIME
        LK_INTERVAL
        LK_UUID
        LK_FLOAT16

    cdef enum:
        CODEC_UNCOMPRESSED
        CODEC_ZSTD
        PROFILE_FAST
        PROFILE_STORAGE
        TU_MILLIS
        TU_MICROS
        TU_NANOS

    cdef struct StrSlice:
        const uint8_t* ptr
        uint32_t len

    cdef cppclass SchemaGroup:
        string name
        int32_t field_id
        bint top

    cdef cppclass ColumnInput:
        ColumnInput() except +
        string name
        PType type
        bint is_utf8
        const uint8_t* validity
        const int32_t* i32
        const int64_t* i64
        const float* f32
        const double* f64
        const uint8_t* boolean
        const StrSlice* strs
        const uint8_t* dec_raw
        LogicalKindPq logical
        int dec_width
        int dec_scale
        int dec_precision
        int ts_unit
        bint ts_utc
        int draken_logical_kind
        bint bloom
        bint alp
        const uint32_t* codes
        uint32_t dict_count
        bint dict_enabled
        bint is_unsigned
        int int_bit_width
        bint is_array
        int array_depth
        int32_t field_id
        vector[int32_t] element_ids
        PType elem_type
        bint elem_is_utf8
        const uint8_t* rep_levels
        const uint8_t* def_levels
        size_t num_levels
        size_t num_elements
        const uint32_t* row_level_offsets
        const uint32_t* row_element_offsets
        int32_t vector_dim
        bint sorted_hint
        bint sorted_descending
        bint sorted_nulls_first
        vector[string] path
        vector[SchemaGroup] groups

    const char* kWriteProfileKey
    const int kStorageProfileVersion

    cdef cppclass ColumnStats:
        bint has_minmax
        vector[uint8_t] min_bytes
        vector[uint8_t] max_bytes
        int64_t null_count

    vector[uint8_t] WriteParquet(const vector[ColumnInput]& cols,
                                 size_t num_rows, int codec,
                                 int profile,
                                 vector[ColumnStats]* out_stats,
                                 size_t max_rows_per_rg,
                                 size_t max_page_bytes,
                                 bint page_index,
                                 size_t row_groups_per_block,
                                 bint statistics,
                                 size_t narrow_chunk_bytes,
                                 size_t narrow_run_blocks,
                                 size_t narrow_held_budget) except + nogil

    cdef cppclass StreamingParquetWriter:
        StreamingParquetWriter(int codec, int profile,
                               size_t max_page_bytes,
                               bint page_index,
                               size_t row_groups_per_block,
                               bint statistics,
                               size_t narrow_chunk_bytes,
                               size_t narrow_run_blocks,
                               size_t narrow_held_budget) except +
        void add_row_group(const vector[ColumnInput]& rg_cols,
                           size_t rg_rows) except + nogil
        vector[uint8_t] take_pending() except + nogil
        vector[uint8_t] finish() except + nogil
        void set_key_value_metadata(const vector[pair[string, string]]& kv) except +
        size_t held_narrow_bytes()
        size_t peak_held_narrow_bytes()
        size_t narrow_demoted_columns()
        size_t narrow_budget_closes()


cdef extern from "variant_encode.hpp" namespace "rugo::variant":

    cdef cppclass ShredType:
        ShredType()


cdef extern from "core/vector_owner.h":
    cdef cppclass VectorOwner:
        pass


cdef extern from "_column_input_build.hpp" namespace "rugo_pq_write":

    # draken columns -> ColumnInputs (the conversion `_encode` drives).
    cdef cppclass RowRange:
        vector[const VectorOwner*] columns
        uint32_t start
        uint32_t length

    cdef cppclass BuildOptions:
        bint use_dict
        bint bloom_all
        bint bloom_by_name
        unordered_set[string] bloom_names
        bint alp_all
        bint alp_by_name
        vector[string] alp_requested
        bint has_sorted_by
        string sorted_by
        bint sorted_descending
        bint vectors_as_lists
        size_t variant_sample_rows

    cdef cppclass VariantShredState:
        bint known

    cdef cppclass ColumnKind:
        bint has
        int type
        bint is_utf8
        int logical
        bint is_unsigned

    cdef cppclass BuiltColumns:
        vector[ColumnInput] cols
        vector[size_t] owners
        vector[ColumnKind] kinds

    void build_column_inputs(const vector[string]& names, const vector[RowRange]& ranges,
                             const BuildOptions& opt, VariantShredState* shred,
                             BuiltColumns& out) except + nogil


cdef extern from "variant_columns.hpp" namespace "rugo_pq_write":

    # A VARIANT column's shredding, learnt from its first row group, and the column
    # itself as the writer's leaf columns (docs/parquet_variant_design.md §5.4).
    ShredType infer_variant(const StrSlice* docs, const uint8_t* validity,
                            size_t rows) except + nogil

    cdef cppclass VariantColumn:
        VariantColumn(const string& name, ShredType type) except +
        void append(const StrSlice* docs, const uint8_t* validity, size_t rows,
                    bint dictionary, vector[ColumnInput]& out) except + nogil


cdef extern from "_parquet_patch.hpp" namespace "rugo_pq_write":

    # Rewrite a parquet file's shape by editing only its footer: surviving
    # columns' encoded pages are copied byte-for-byte, never decoded. See
    # _parquet_patch.hpp for why the source's own schema is the authority on
    # the bytes being copied.
    vector[uint8_t] PatchParquetColumnsByName(
        const uint8_t* src, size_t src_len,
        const vector[string]& drop,
        const vector[pair[string, string]]& rename,
        const vector[string]& add,
        const vector[pair[string, string]]& retype) except + nogil

    # Concatenate row groups of same-schema files, chunks copied byte-for-byte.
    cdef cppclass AppendSegment:
        const uint8_t* src
        size_t len
        vector[int64_t] row_groups

    vector[uint8_t] AppendParquetRowGroups(
        const vector[AppendSegment]& segments) except + nogil
