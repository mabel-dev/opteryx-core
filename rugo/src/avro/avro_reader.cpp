#include "avro_reader.hpp"
#include "core/host_cpus.h"  // draken_host_cpus: the one host CPU count

#include <atomic>
#include <exception>
#include <mutex>
#include <thread>
#include <algorithm>
#include <cmath>
#include <cstring>
#include <map>
#include <memory>
#include <stdexcept>

#include "avro_container.hpp"
#include "avro_schema.hpp"
#include "avro_varint.hpp"
#include "base64/_base64.h"         // mabel bintob64 (exported by draken_native)
#include "core/alloc.h"
#include "core/append_buffer.h"
#include "interop/value_format.hpp" // the NESTEDJSON value rendering, shared with parquet
#include "ops/float_ops.h"          // fp_canon: -0.0 / NaN canon, as parquet's renderer
#include "yyjson.h"                 // field defaults (compile time only)

namespace rugo::avro {

// ── AvroColumn ownership ────────────────────────────────────────────────────

void AvroColumn::steal(AvroColumn& o) noexcept {
    kind = o.kind; type = o.type; length = o.length;
    data = o.data; validity = o.validity; slots = o.slots; arena = o.arena;
    arena_len = o.arena_len; codes = o.codes; dict_len = o.dict_len;
    precision = o.precision; scale = o.scale; time_unit = o.time_unit;
    offsets = o.offsets; child_validity = o.child_validity;
    child_type = o.child_type; child_length = o.child_length;
    child_col = std::move(o.child_col);
    o.disown();
}

void AvroColumn::release_all() noexcept {
    draken_free(data); draken_free(validity); draken_free(slots); draken_free(arena); draken_free(codes);
    draken_free(offsets); draken_free(child_validity);
    child_col.reset();   // frees the nested child's own buffers
    disown();
}

namespace {

[[noreturn]] void fail(const std::string& msg) { throw std::runtime_error("Avro: " + msg); }

// ── the program (docs §5.1) ─────────────────────────────────────────────────

enum Code : uint8_t {
    // reads: write row r of column `col`
    R_BOOL, R_INT32, R_INT64, R_FLOAT, R_DOUBLE, R_BYTES, R_FIXED, R_ENUM,
    R_TIME_MS,       // int millis -> int64 micros
    R_TS_MS,         // long millis -> int64 micros (checked)
    R_IPV4,          // long 0..4294967295 -> uint32 (anything else fails)
    R_DEC_BYTES64, R_DEC_BYTES128, R_DEC_FIXED64, R_DEC_FIXED128,
    R_UUID_STR,      // string uuid -> 16 bytes (strict 8-4-4-4-12; anything else fails)
    R_UUID_FIXED,    // fixed(16) uuid -> its 16 bytes
    // reader-schema promotions (docs §19.3)
    R_INT_AS_I64, R_INT_AS_F32, R_INT_AS_F64, R_LONG_AS_F32, R_LONG_AS_F64, R_FLOAT_AS_F64,
    R_ENUM_MAP,      // writer enum index -> reader index through enum_maps[sub ..]
    R_ARRAY,         // ARRAY column `col`; its items are read into child column `arg`
    R_JSON,          // render the `sub` J_* ops that follow as JSON text into `col`
    // skips
    S_VARINTS,       // `arg` consecutive varints (int / long / enum fields)
    S_FIXED, S_BYTES, S_ARRAY, S_MAP,
    // fused skips (docs §24): a nullable simple value, and an array / map whose items
    // are a simple value — skipped in place, with no sub-program and no recursion
    S_OPT_VARINT, S_OPT_BYTES, S_OPT_FIXED,
    S_ARRAY_VARINT, S_ARRAY_BYTES, S_ARRAY_FIXED,
    S_MAP_VARINT, S_MAP_BYTES, S_MAP_FIXED,
    // ["null", T]: on the null branch, NULL the listed columns and jump past T's ops
    OPT,
    // JSON rendering (inside R_JSON), the parquet NESTEDJSON rules
    J_LIT,           // append literal `arg`
    J_BOOL, J_INT, J_LONG, J_FLOAT, J_DOUBLE, J_STR, J_B64, J_FIXED_B64, J_ENUM,
    J_DATE, J_TIME_MS, J_TIME_US, J_TS_MS, J_TS_US, J_DEC_BYTES, J_DEC_FIXED,
    J_UUID_STR, J_UUID_FIXED,  // a uuid as lowercase 8-4-4-4-12 text, quoted
    J_ARRAY, J_MAP,  // items/values are the `sub` ops that follow
    J_OPT,           // null branch -> `null`, else the `sub` ops that follow
    // a record whose fields the reader schema orders differently from the file:
    J_REC_BEGIN,     // open a frame of `arg` slots
    J_SLOT,          // render the `sub` ops that follow into slot `arg`
    J_REC_END,       // write the record: rec_table[arg .. arg + 2*col) = (key lit, slot | ~default lit)
};

struct Op {
    Code     code;
    uint8_t  null_branch = 0;  // OPT / J_OPT
    uint32_t col = 0;          // R_*: column. OPT: first entry in null_cols.
                               // J_ENUM: symbol count. J_DEC_*: precision. J_REC_END: fields
    uint32_t arg = 0;          // R_FIXED/S_FIXED/R_DEC_FIXED*/J_FIXED_B64/J_DEC_FIXED: byte size.
                               // R_ENUM/R_ENUM_MAP: writer symbol count. R_ARRAY: child column.
                               // OPT: null_cols count. J_LIT: literal. J_ENUM: first literal.
                               // J_REC_BEGIN: slots. J_SLOT: slot. J_REC_END: rec_table offset
    uint32_t sub = 0;          // OPT/S_ARRAY/S_MAP/R_ARRAY/R_JSON/J_ARRAY/J_MAP/J_OPT/J_SLOT: length
                               // of the sub-program that follows. R_DEC_*: precision.
                               // J_DEC_*: scale. R_ENUM_MAP: enum_maps offset
};

struct ColSpec {
    std::string name;
    OutKind     kind = OutKind::Raw;
    DrakenType  type = DRAKEN_INT64;
    uint32_t    width = 0;          // bytes per row for fixed-width data
    bool        nullable = false;
    bool        hidden = false;     // an ARRAY's child: grows per element, not per row
    uint32_t    child = 0;          // Array: the child column
    uint8_t     precision = 0, scale = 0;
    const std::vector<std::string>* symbols = nullptr;  // Dict
    // ConstRaw / ConstString: the one value (fixed-width bytes, or string bytes),
    // or NULL for every row.
    std::string const_value;
    bool        const_null = false;
};

struct Program {
    std::vector<Op>          ops;
    std::vector<uint32_t>    null_cols;
    std::vector<ColSpec>     cols;      // [0, n_out) are output columns, then hidden children
    std::vector<std::string> lits;      // J_LIT text
    std::vector<uint32_t>    enum_maps; // R_ENUM_MAP tables
    std::vector<int64_t>     rec_table; // J_REC_END: (key literal, slot or ~default literal) pairs
    size_t                   n_out = 0;
};

// One decoded record's bytes: its first byte and the end of the payload it is in.
struct RowSpan {
    const uint8_t* p;
    const uint8_t* end;
};

// A requested path, as a trie over field names.
struct Req {
    std::map<std::string, Req> kids;
    int col = -1;
    std::string path;
};

std::string quoted(const std::string& s) {
    std::string o;
    rugo_text::json_string(o, s.data(), s.size());
    return o;
}

const Node* unwrap(const Node* t) { return t->kind == Kind::Union ? t->value_branch() : t; }

// Big-endian two's complement -> __int128. Longer than 16 bytes only with redundant
// sign-extension bytes.
__int128 be_twos(const uint8_t* b, uint64_t n) {
    if (n == 0) return 0;
    const uint8_t ext = (b[0] & 0x80) ? 0xFF : 0x00;
    while (n > 16) {
        if (b[0] != ext || ((b[1] & 0x80) != (ext & 0x80))) fail("a decimal value is wider than 128 bits");
        ++b; --n;
    }
    unsigned __int128 u = ext ? ~static_cast<unsigned __int128>(0) : 0;
    for (uint64_t i = 0; i < n; ++i) u = (u << 8) | b[i];
    return static_cast<__int128>(u);
}

// pow10[i] as __int128, i = 0..38: the exclusive bound on |unscaled| for precision i.
struct Pow10 {
    __int128 v[39];
    Pow10() { v[0] = 1; for (int i = 1; i < 39; ++i) v[i] = v[i - 1] * 10; }
};
const Pow10& pow10() { static const Pow10 t; return t; }

__int128 checked_decimal(const uint8_t* b, uint64_t n, uint32_t precision) {
    const __int128 v = be_twos(b, n);
    const __int128 lim = pow10().v[precision];
    if (v >= lim || v <= -lim) fail("a decimal value exceeds its declared precision " + std::to_string(precision));
    return v;
}

// ── field defaults (docs §16) ───────────────────────────────────────────────

// An Avro default as a value. JSON text is parsed at compile time only.
class DefaultValue {
public:
    DefaultValue(const std::string& json, const std::string& col)
        : doc_(yyjson_read(json.data(), json.size(), 0), [](yyjson_doc* d) { yyjson_doc_free(d); }), col_(col) {
        if (!doc_) fail("column '" + col + "': its default is not valid JSON");
        v_ = yyjson_doc_get_root(doc_.get());
    }
    bool is_null() const { return yyjson_is_null(v_); }
    bool boolean() const { if (!yyjson_is_bool(v_)) bad("a boolean"); return yyjson_get_bool(v_); }
    int64_t integer(int64_t lo, int64_t hi) const {
        if (!yyjson_is_int(v_)) bad("an integer");
        const int64_t i = yyjson_get_sint(v_);
        if (yyjson_is_uint(v_) && yyjson_get_uint(v_) > static_cast<uint64_t>(INT64_MAX)) bad("an integer in range");
        if (i < lo || i > hi) bad("an integer in range");
        return i;
    }
    double real() const {
        if (yyjson_is_num(v_)) return yyjson_get_num(v_);
        if (yyjson_is_str(v_)) {
            const std::string s(yyjson_get_str(v_), yyjson_get_len(v_));
            if (s == "NaN") return std::nan("");
            if (s == "Infinity") return HUGE_VAL;
            if (s == "-Infinity") return -HUGE_VAL;
        }
        bad("a number");
    }
    std::string text() const {
        if (!yyjson_is_str(v_)) bad("a string");
        return std::string(yyjson_get_str(v_), yyjson_get_len(v_));
    }
    // bytes / fixed defaults: a JSON string whose code points 0-255 are the bytes.
    std::string bytes() const {
        const std::string s = text();
        std::string out;
        for (size_t i = 0; i < s.size();) {
            const uint8_t b = static_cast<uint8_t>(s[i]);
            uint32_t cp;
            if (b < 0x80) { cp = b; i += 1; }
            else if ((b & 0xE0) == 0xC0 && i + 1 < s.size()) {
                cp = ((b & 0x1Fu) << 6) | (static_cast<uint8_t>(s[i + 1]) & 0x3Fu);
                i += 2;
            } else bad("a byte string (code points 0-255)");
            if (cp > 255) bad("a byte string (code points 0-255)");
            out.push_back(static_cast<char>(cp));
        }
        return out;
    }

private:
    [[noreturn]] void bad(const char* what) const { fail("column '" + col_ + "': its default is not " + what); }
    std::unique_ptr<yyjson_doc, void (*)(yyjson_doc*)> doc_;
    yyjson_val* v_ = nullptr;
    std::string col_;
};

// ── the compiler: writer schema (the file's) resolved against the reader's ─────

class Compiler {
public:
    // `schema_name` names the schema columns resolve against, for error messages.
    Compiler(Program& p, const char* schema_name) : p_(p), schema_name_(schema_name) {}

    void compile_root(const Node* w, const Node* r, Req& req) {
        // Schema::parse guarantees record roots (non-record schemas are wrapped as `value`).
        compile_record(w, r, req);
    }

private:
    Program& p_;
    const char* schema_name_;
    size_t fuse_floor_ = 0;  // ops at or after this index may be fused with the next op

    void push(const Op& op) { p_.ops.push_back(op); }
    bool can_fuse(Code c) const { return p_.ops.size() > fuse_floor_ && p_.ops.back().code == c; }

    // Fixed-size skips fuse: consecutive skipped float/double/fixed fields cost one op.
    void skip_fixed(uint32_t n) {
        if (n == 0) return;
        if (can_fuse(S_FIXED)) { p_.ops.back().arg += n; return; }
        push(Op{S_FIXED, 0, 0, n, 0});
    }

    // Adjacent JSON literals fuse: `{"a":` is one op.
    void lit(const std::string& s) {
        if (can_fuse(J_LIT)) { p_.lits[p_.ops.back().arg] += s; return; }
        push(Op{J_LIT, 0, 0, add_lit(s), 0});
    }
    uint32_t add_lit(const std::string& s) {
        p_.lits.push_back(s);
        return static_cast<uint32_t>(p_.lits.size() - 1);
    }

    // Open a sub-program after op `at`; close() records its length and fences fusion.
    size_t open(const Op& op) { push(op); fuse_floor_ = p_.ops.size(); return p_.ops.size() - 1; }
    void close(size_t at) {
        p_.ops[at].sub = static_cast<uint32_t>(p_.ops.size() - at - 1);
        fuse_floor_ = p_.ops.size();
    }

    void collect_cols(const Req& r, std::vector<uint32_t>& out) {
        if (r.col >= 0) out.push_back(static_cast<uint32_t>(r.col));
        for (auto& kv : r.kids) collect_cols(kv.second, out);
    }

    void mark_nullable(const Req& r) {
        if (r.col >= 0) p_.cols[static_cast<size_t>(r.col)].nullable = true;
        for (auto& kv : r.kids) mark_nullable(kv.second);
    }

    [[noreturn]] static void nullable_into_required(const std::string& col) {
        fail("column '" + col + "' is nullable in the file but required in the reader schema");
    }

    // The reader field a writer field resolves to: by field-id when the writer field
    // carries one and the reader record uses ids, else by name. -1 = none.
    static int match(const Field& wf, const Node* r) {
        bool r_ids = false;
        for (const Field& rf : r->fields) r_ids |= rf.field_id >= 0;
        for (size_t i = 0; i < r->fields.size(); ++i) {
            const Field& rf = r->fields[i];
            if (wf.field_id >= 0 && r_ids ? rf.field_id == wf.field_id : rf.name == wf.name)
                return static_cast<int>(i);
        }
        return -1;
    }

    // Writer field i -> reader field index (or -1); a reader field matched twice is refused.
    static std::vector<int> match_all(const Node* w, const Node* r, const std::string& where) {
        std::vector<int> m(w->fields.size());
        std::vector<char> taken(r->fields.size(), 0);
        for (size_t i = 0; i < w->fields.size(); ++i) {
            m[i] = match(w->fields[i], r);
            if (m[i] >= 0) {
                if (taken[static_cast<size_t>(m[i])])
                    fail("two of the file's fields resolve to reader field '" + r->fields[static_cast<size_t>(m[i])].name +
                         "'" + where);
                taken[static_cast<size_t>(m[i])] = 1;
            }
        }
        return m;
    }

    void compile_record(const Node* w, const Node* r, Req& req) {
        const std::vector<int> m = match_all(w, r, "");
        std::vector<char> matched(r->fields.size(), 0);
        for (size_t i = 0; i < w->fields.size(); ++i) {
            const Field& wf = w->fields[i];
            if (m[i] < 0) { emit_skip(wf.type); continue; }
            const Field& rf = r->fields[static_cast<size_t>(m[i])];
            matched[static_cast<size_t>(m[i])] = 1;
            auto it = req.kids.find(rf.name);
            if (it == req.kids.end()) { emit_skip(wf.type); continue; }
            compile_field(wf.type, rf.type, it->second);
        }
        for (auto& kv : req.kids) {
            int ri = -1;
            for (size_t i = 0; i < r->fields.size(); ++i)
                if (r->fields[i].name == kv.first) ri = static_cast<int>(i);
            if (ri < 0) fail("column '" + kv.second.path + "' is not in " + std::string(schema_name_));
            if (!matched[static_cast<size_t>(ri)]) absent(r->fields[static_cast<size_t>(ri)], kv.second);
        }
    }

    void compile_field(const Node* wt, const Node* rt, Req& req) {
        if (req.col >= 0 && !req.kids.empty())
            fail("column '" + req.path + "' is selected both whole and by a field inside it");
        if (req.col >= 0) { emit_read(wt, rt, static_cast<uint32_t>(req.col)); return; }
        // An intermediate: must be a record, or a nullable record, on both sides.
        const Node* wrec = unwrap(wt);
        const Node* rrec = unwrap(rt);
        if (rrec->kind != Kind::Record)
            fail("column '" + req.path + "' is a " + kind_name(rrec->kind) + ", so fields inside it cannot be selected");
        if (wrec->kind != Kind::Record)
            fail("column '" + req.path + "' is a " + kind_name(wrec->kind) + " in the file, not a record");
        if (wt->kind == Kind::Union) {
            if (rt->kind != Kind::Union) nullable_into_required(req.path);
            std::vector<uint32_t> nc;
            collect_cols(req, nc);
            mark_nullable(req);
            const size_t at = open(Op{OPT, wt->null_branch, static_cast<uint32_t>(p_.null_cols.size()),
                                      static_cast<uint32_t>(nc.size()), 0});
            p_.null_cols.insert(p_.null_cols.end(), nc.begin(), nc.end());
            compile_record(wrec, rrec, req);
            close(at);
        } else {
            compile_record(wrec, rrec, req);
        }
    }

    void emit_read(const Node* wt, const Node* rt, uint32_t col) {
        if (wt->kind == Kind::Union) {
            if (rt->kind != Kind::Union) nullable_into_required(p_.cols[col].name);
            p_.cols[col].nullable = true;
            const size_t at = open(Op{OPT, wt->null_branch, static_cast<uint32_t>(p_.null_cols.size()), 1, 0});
            p_.null_cols.push_back(col);
            emit_read_value(wt->value_branch(), rt->value_branch(), col);
            close(at);
            return;
        }
        emit_read_value(wt, unwrap(rt), col);
    }

    // An ARRAY child must be a plain scalar Draken ARRAY can hold.
    static bool array_scalar(const Node* t) {
        switch (t->kind) {
            case Kind::Boolean: case Kind::Float: case Kind::Double: return true;
            case Kind::Int: case Kind::Long: case Kind::String: case Kind::Bytes: case Kind::Fixed:
                return t->logical == Logical::None;
            default: return false;
        }
    }

    // What sits at the bottom of an array nest.
    static const Node* array_core(const Node* t) {
        while (t->kind == Kind::Array) t = unwrap(t->items);
        return t;
    }

    // Nested shapes rendered as JSON text: records, maps, and arrays (of arrays ...) whose elements are
    // records / maps, or a scalar Draken ARRAY cannot hold (a logical type, an enum)
    // (docs/UUID_AND_NESTED_COLUMNS_DESIGN.md ND1/ND2). An array nest over a plain scalar is a nested
    // ARRAY, as the parquet scan builds it.
    static bool is_json(const Node* t) {
        if (t->kind == Kind::Record || t->kind == Kind::Map) return true;
        if (t->kind != Kind::Array) return false;
        return !array_scalar(array_core(t));
    }

    // May a value written as `w` be read as `r`? (the spec's promotions)
    static bool promotes(Kind w, Kind r) {
        if (w == r) return true;
        switch (w) {
            case Kind::Int:    return r == Kind::Long || r == Kind::Float || r == Kind::Double;
            case Kind::Long:   return r == Kind::Float || r == Kind::Double;
            case Kind::Float:  return r == Kind::Double;
            case Kind::String: return r == Kind::Bytes;
            case Kind::Bytes:  return r == Kind::String;
            // Not in the Avro spec: an Iceberg `fixed(L)` column binds as VARBINARY, whose reader
            // schema can only say `bytes`. The file's fixed is read as the same bytes (length checked
            // by the file's own fixed size); the reader never needs to know L.
            case Kind::Fixed:  return r == Kind::Bytes;
            default:           return false;
        }
    }

    void check_compatible(const Node* w, const Node* r, const std::string& col) {
        if (!promotes(w->kind, r->kind))
            fail("column '" + col + "': the file's " + kind_name(w->kind) + " cannot be read as " + kind_name(r->kind));
        if (w->kind == Kind::Fixed && r->kind == Kind::Fixed && w->fixed_size != r->fixed_size)
            fail("column '" + col + "': the file's fixed(" + std::to_string(w->fixed_size) + ") cannot be read as fixed(" +
                 std::to_string(r->fixed_size) + ")");
        if (w->kind == Kind::Enum)
            for (const std::string& s : w->symbols) {
                bool found = false;
                for (const std::string& t : r->symbols) found |= (s == t);
                if (!found) fail("column '" + col + "': the file's enum symbol '" + s + "' is not in the reader's enum");
            }
    }

    void set_spec(uint32_t col, OutKind k, DrakenType dt, uint32_t w) {
        ColSpec& cs = p_.cols[col];
        cs.kind = k; cs.type = dt; cs.width = w;
    }

    void emit_read_value(const Node* w, const Node* r, uint32_t col) {
        // NB: p_.cols may grow below (an ARRAY child) — index, never hold a reference.
        const std::string name = p_.cols[col].name;
        if (w->kind == Kind::Null) fail("column '" + name + "' has type null, which is not supported");
        if (is_json(w)) {
            if (r->kind != w->kind)
                fail("column '" + name + "': the file's " + kind_name(w->kind) + " cannot be read as " + kind_name(r->kind));
            set_spec(col, OutKind::String, DRAKEN_NVARCHAR, 0);
            const size_t at = open(Op{R_JSON, 0, col, 0, 0});
            emit_json(w, r, name);
            close(at);
            return;
        }
        if (w->kind == Kind::Array) {
            if (r->kind != Kind::Array)
                fail("column '" + name + "': the file's array cannot be read as " + kind_name(r->kind));
            ColSpec child;
            child.name = name + "[]";
            child.hidden = true;
            p_.cols.push_back(std::move(child));
            const uint32_t ci = static_cast<uint32_t>(p_.cols.size() - 1);
            set_spec(col, OutKind::Array, DRAKEN_ARRAY, 0);
            p_.cols[col].child = ci;
            const size_t at = open(Op{R_ARRAY, 0, col, ci, 0});
            emit_read(w->items, r->items, ci);
            close(at);
            return;
        }
        if (unwrap(r)->kind == Kind::Array && w->kind != Kind::Array)
            fail("column '" + name + "': the file's " + kind_name(w->kind) + " cannot be read as array");
        check_compatible(w, r, name);
        // Logical types follow the FILE (fastavro / Apache): the writer's logical type
        // decides the column; the reader's is not consulted.
        if (w->logical != Logical::None) { emit_plain(w, col); return; }
        if (w->kind == Kind::Enum) {
            if (w->symbols == r->symbols) { emit_plain(w, col); return; }
            set_spec(col, OutKind::Dict, DRAKEN_VARCHAR, 0);
            p_.cols[col].symbols = &r->symbols;
            const uint32_t off = static_cast<uint32_t>(p_.enum_maps.size());
            for (const std::string& s : w->symbols)
                for (size_t j = 0; j < r->symbols.size(); ++j)
                    if (r->symbols[j] == s) p_.enum_maps.push_back(static_cast<uint32_t>(j));
            push(Op{R_ENUM_MAP, 0, col, static_cast<uint32_t>(w->symbols.size()), off});
            return;
        }
        auto raw = [&](Code c, DrakenType dt, uint32_t width) {
            set_spec(col, OutKind::Raw, dt, width);
            push(Op{c, 0, col, 0, 0});
        };
        switch (w->kind) {
            case Kind::Int:
                if (r->kind == Kind::Long) { raw(R_INT_AS_I64, DRAKEN_INT64, 8); return; }
                if (r->kind == Kind::Float) { raw(R_INT_AS_F32, DRAKEN_FLOAT32, 4); return; }
                if (r->kind == Kind::Double) { raw(R_INT_AS_F64, DRAKEN_FLOAT64, 8); return; }
                break;
            case Kind::Long:
                if (r->kind == Kind::Float) { raw(R_LONG_AS_F32, DRAKEN_FLOAT32, 4); return; }
                if (r->kind == Kind::Double) { raw(R_LONG_AS_F64, DRAKEN_FLOAT64, 8); return; }
                break;
            case Kind::Float:
                if (r->kind == Kind::Double) { raw(R_FLOAT_AS_F64, DRAKEN_FLOAT64, 8); return; }
                break;
            case Kind::String:
            case Kind::Bytes:
                // string <-> bytes: the same bytes, the reader's tag
                set_spec(col, OutKind::String, r->kind == Kind::String ? DRAKEN_VARCHAR : DRAKEN_VARBINARY, 0);
                push(Op{R_BYTES, 0, col, 0, 0});
                return;
            default:
                break;
        }
        emit_plain(w, col);
    }

    // A scalar read with the file's own type (and logical type).
    void emit_plain(const Node* t, uint32_t col) {
        const std::string name = p_.cols[col].name;
        auto raw = [&](Code c, DrakenType dt, uint32_t w) { set_spec(col, OutKind::Raw, dt, w); push(Op{c, 0, col, 0, 0}); };
        switch (t->kind) {
            case Kind::Boolean: raw(R_BOOL, DRAKEN_BOOL, 0); return;
            case Kind::Int:
                if (t->logical == Logical::Date) { raw(R_INT32, DRAKEN_DATE32, 4); return; }
                if (t->logical == Logical::TimeMillis) {
                    set_spec(col, OutKind::Time64, DRAKEN_TIME64, 8);
                    push(Op{R_TIME_MS, 0, col, 0, 0});
                    return;
                }
                raw(R_INT32, DRAKEN_INT32, 4);
                return;
            case Kind::Long:
                if (t->logical == Logical::TimeMicros) {
                    set_spec(col, OutKind::Time64, DRAKEN_TIME64, 8);
                    push(Op{R_INT64, 0, col, 0, 0});
                    return;
                }
                if (t->logical == Logical::None && t->opteryx_type == "IPV4") {
                    // The rugo writer's side channel (docs/AVRO_WRITER_DESIGN.md D9): a long
                    // carrying a Draken IPV4 reads back as UINT32 + the IPV4 descriptor.
                    set_spec(col, OutKind::Ipv4, DRAKEN_UINT32, 4);
                    push(Op{R_IPV4, 0, col, 0, 0});
                    return;
                }
                if (t->logical == Logical::TimestampMillis || t->logical == Logical::TimestampMicros) {
                    set_spec(col, OutKind::Timestamp, DRAKEN_TIMESTAMP64, 8);
                    push(Op{t->logical == Logical::TimestampMillis ? R_TS_MS : R_INT64, 0, col, 0, 0});
                    return;
                }
                raw(R_INT64, DRAKEN_INT64, 8);
                return;
            case Kind::Float:  raw(R_FLOAT, DRAKEN_FLOAT32, 4); return;
            case Kind::Double: raw(R_DOUBLE, DRAKEN_FLOAT64, 8); return;
            case Kind::Bytes:
            case Kind::Fixed:
            case Kind::String: {
                if (t->logical == Logical::Uuid) {
                    // DRAKEN_UUID: 16 bytes, network order (docs/UUID_TYPE_DESIGN.md).
                    // The schema parser admits uuid only on string or fixed(16).
                    set_spec(col, OutKind::Raw, DRAKEN_UUID, 16);
                    push(Op{t->kind == Kind::Fixed ? R_UUID_FIXED : R_UUID_STR, 0, col, 16, 0});
                    return;
                }
                if (t->logical == Logical::Decimal) {
                    const bool wide = t->precision > 18;
                    set_spec(col, wide ? OutKind::Decimal128 : OutKind::Decimal64,
                             wide ? DRAKEN_DECIMAL128 : DRAKEN_DECIMAL, wide ? 16 : 8);
                    p_.cols[col].precision = t->precision;
                    p_.cols[col].scale = t->scale;
                    const Code c = t->kind == Kind::Fixed ? (wide ? R_DEC_FIXED128 : R_DEC_FIXED64)
                                                          : (wide ? R_DEC_BYTES128 : R_DEC_BYTES64);
                    push(Op{c, 0, col, t->fixed_size, static_cast<uint32_t>(t->precision)});
                    return;
                }
                set_spec(col, OutKind::String, t->kind == Kind::String ? DRAKEN_VARCHAR : DRAKEN_VARBINARY, 0);
                if (t->kind == Kind::Fixed) push(Op{R_FIXED, 0, col, t->fixed_size, 0});
                else push(Op{R_BYTES, 0, col, 0, 0});
                return;
            }
            case Kind::Enum:
                set_spec(col, OutKind::Dict, DRAKEN_VARCHAR, 0);
                p_.cols[col].symbols = &t->symbols;
                push(Op{R_ENUM, 0, col, static_cast<uint32_t>(t->symbols.size()), 0});
                return;
            default:
                fail("column '" + name + "': unexpected " + kind_name(t->kind));
        }
    }

    // ── JSON text (parquet's NESTEDJSON rules), resolved against the reader ──

    void emit_json(const Node* w, const Node* r, const std::string& col) {
        if (w->kind == Kind::Union) {
            if (r->kind != Kind::Union) nullable_into_required(col);
            const size_t at = open(Op{J_OPT, w->null_branch});
            emit_json(w->value_branch(), r->value_branch(), col);
            close(at);
            return;
        }
        r = unwrap(r);
        if (w->kind == Kind::Null) { lit("null"); return; }
        if (w->kind == Kind::Record) {
            if (r->kind != Kind::Record) fail("column '" + col + "': the file's record cannot be read as " + kind_name(r->kind));
            emit_json_record(w, r, col);
            return;
        }
        if (w->kind == Kind::Array || w->kind == Kind::Map) {
            if (r->kind != w->kind)
                fail("column '" + col + "': the file's " + kind_name(w->kind) + " cannot be read as " + kind_name(r->kind));
            const size_t at = open(Op{w->kind == Kind::Array ? J_ARRAY : J_MAP});
            emit_json(w->kind == Kind::Array ? w->items : w->values, w->kind == Kind::Array ? r->items : r->values, col);
            close(at);
            return;
        }
        check_compatible(w, r, col);
        if (w->logical == Logical::None && (w->kind == Kind::String || w->kind == Kind::Bytes)) {
            push(Op{r->kind == Kind::String ? J_STR : J_B64});  // string <-> bytes: the reader's rendering
            return;
        }
        emit_json_scalar(w, col);
    }

    void emit_json_scalar(const Node* t, const std::string& col) {
        switch (t->kind) {
            case Kind::Boolean: push(Op{J_BOOL}); return;
            case Kind::Int:
                push(Op{t->logical == Logical::Date ? J_DATE : t->logical == Logical::TimeMillis ? J_TIME_MS : J_INT});
                return;
            case Kind::Long:
                push(Op{t->logical == Logical::TimeMicros        ? J_TIME_US
                        : t->logical == Logical::TimestampMillis ? J_TS_MS
                        : t->logical == Logical::TimestampMicros ? J_TS_US
                                                                 : J_LONG});
                return;
            case Kind::Float: push(Op{J_FLOAT}); return;
            case Kind::Double: push(Op{J_DOUBLE}); return;
            case Kind::String:
            case Kind::Bytes:
            case Kind::Fixed:
                if (t->logical == Logical::Uuid) {
                    push(Op{t->kind == Kind::Fixed ? J_UUID_FIXED : J_UUID_STR, 0, 0, 16, 0});
                    return;
                }
                if (t->logical == Logical::Decimal) {
                    push(Op{t->kind == Kind::Fixed ? J_DEC_FIXED : J_DEC_BYTES, 0, t->precision, t->fixed_size, t->scale});
                    return;
                }
                if (t->kind == Kind::String) push(Op{J_STR});
                else if (t->kind == Kind::Bytes) push(Op{J_B64});
                else push(Op{J_FIXED_B64, 0, 0, t->fixed_size, 0});
                return;
            case Kind::Enum: {
                const uint32_t first = static_cast<uint32_t>(p_.lits.size());
                for (const std::string& s : t->symbols) p_.lits.push_back(quoted(s));
                push(Op{J_ENUM, 0, static_cast<uint32_t>(t->symbols.size()), first, 0});
                return;
            }
            default:
                fail("column '" + col + "': unexpected " + kind_name(t->kind));
        }
    }

    static std::string member_key(const Node* r, size_t i) {
        return (i == 0 ? "{" : ",") + quoted(r->fields[i].name) + ":";
    }

    void emit_json_record(const Node* w, const Node* r, const std::string& col) {
        const std::vector<int> m = match_all(w, r, " in column '" + col + "'");
        std::vector<char> matched(r->fields.size(), 0);
        bool in_order = true;
        int last = -1;
        for (int ri : m) {
            if (ri < 0) continue;
            matched[static_cast<size_t>(ri)] = 1;
            in_order &= ri > last;
            last = ri;
        }
        if (r->fields.empty()) {
            for (const Field& wf : w->fields) emit_skip(wf.type);
            lit("{}");
            return;
        }
        if (in_order) {
            // Direct: the file's fields arrive in the reader's order; a reader-only field
            // is its default literal, written where it belongs.
            size_t next = 0;
            auto defaults_until = [&](size_t limit) {
                for (; next < limit; ++next) {
                    lit(member_key(r, next));
                    lit(default_json(r->fields[next], col));
                }
            };
            for (size_t i = 0; i < w->fields.size(); ++i) {
                if (m[i] < 0) { emit_skip(w->fields[i].type); continue; }
                const size_t ri = static_cast<size_t>(m[i]);
                defaults_until(ri);
                lit(member_key(r, ri));
                emit_json(w->fields[i].type, r->fields[ri].type, col);
                next = ri + 1;
            }
            defaults_until(r->fields.size());
            lit("}");
            return;
        }
        // Reordered: render each field into its slot, then write them in the reader's order.
        push(Op{J_REC_BEGIN, 0, 0, static_cast<uint32_t>(r->fields.size()), 0});
        for (size_t i = 0; i < w->fields.size(); ++i) {
            if (m[i] < 0) { emit_skip(w->fields[i].type); continue; }
            const size_t at = open(Op{J_SLOT, 0, 0, static_cast<uint32_t>(m[i]), 0});
            emit_json(w->fields[i].type, r->fields[static_cast<size_t>(m[i])].type, col);
            close(at);
        }
        const uint32_t off = static_cast<uint32_t>(p_.rec_table.size());
        for (size_t i = 0; i < r->fields.size(); ++i) {
            p_.rec_table.push_back(add_lit(member_key(r, i)));
            p_.rec_table.push_back(matched[i] ? static_cast<int64_t>(i) : ~static_cast<int64_t>(add_lit(default_json(r->fields[i], col))));
        }
        push(Op{J_REC_END, 0, static_cast<uint32_t>(r->fields.size()), off, 0});
        fuse_floor_ = p_.ops.size();
    }

    // A reader-only field inside a JSON column: its default as JSON text (NULL when it
    // has none, as a top-level reader-only column). Record / map / array defaults are
    // refused (docs §16).
    std::string default_json(const Field& f, const std::string& col) {
        if (!f.has_default) return "null";
        const DefaultValue d(f.default_json, col);
        // A union's default is for its FIRST branch.
        const Node* t = f.type->kind == Kind::Union ? f.type->branches[0] : f.type;
        std::string o;
        switch (t->kind) {
            case Kind::Null:
                if (!d.is_null()) fail("column '" + col + "': the default of '" + f.name + "' is not null");
                return "null";
            case Kind::Boolean: return d.boolean() ? "true" : "false";
            case Kind::Int:
            case Kind::Long: {
                const int64_t v = t->kind == Kind::Int ? d.integer(INT32_MIN, INT32_MAX) : d.integer(INT64_MIN, INT64_MAX);
                if (t->logical == Logical::Date) rugo_text::fmt_date_quoted(o, static_cast<int32_t>(v));
                else if (t->logical == Logical::TimeMillis) rugo_text::fmt_time_quoted(o, v, rugo_text::U_MS);
                else if (t->logical == Logical::TimeMicros) rugo_text::fmt_time_quoted(o, v, rugo_text::U_US);
                else if (t->logical == Logical::TimestampMillis) rugo_text::fmt_timestamp_quoted(o, v, rugo_text::U_MS);
                else if (t->logical == Logical::TimestampMicros) rugo_text::fmt_timestamp_quoted(o, v, rugo_text::U_US);
                else rugo_text::fmt_int64(o, v);
                return o;
            }
            case Kind::Float:
            case Kind::Double: {
                const double v = d.real();
                if (std::isnan(v) || std::isinf(v)) return "null";
                if (t->kind == Kind::Float) rugo_text::fmt_float(o, static_cast<float>(v));
                else rugo_text::fmt_double(o, v);
                return o;
            }
            case Kind::String:
                if (t->logical == Logical::Uuid) {
                    uint8_t u[16];
                    const std::string txt = d.text();
                    if (!draken::ops::uuid_parse(txt.data(), txt.size(), u))
                        fail("column '" + col + "': the default of '" + f.name + "' is not a uuid");
                    rugo_text::fmt_uuid_quoted(o, u);
                    return o;
                }
                return quoted(d.text());
            case Kind::Bytes:
            case Kind::Fixed: {
                const std::string b = d.bytes();
                if (t->kind == Kind::Fixed && b.size() != t->fixed_size)
                    fail("column '" + col + "': the default of '" + f.name + "' is not " + std::to_string(t->fixed_size) + " bytes");
                if (t->logical == Logical::Decimal) {
                    rugo_text::fmt_decimal(o, checked_decimal(reinterpret_cast<const uint8_t*>(b.data()), b.size(), t->precision), t->scale);
                    return o;
                }
                if (t->logical == Logical::Uuid) {
                    rugo_text::fmt_uuid_quoted(o, reinterpret_cast<const uint8_t*>(b.data()));
                    return o;
                }
                o.push_back('"');
                const size_t at = o.size();
                o.resize(at + b64_encoded_size(b.size()));
                bintob64(&o[at], b.data(), b.size());
                o.resize(at + b64_encoded_size(b.size()) - 1);
                o.push_back('"');
                return o;
            }
            case Kind::Enum: {
                const std::string s = d.text();
                bool found = false;
                for (const std::string& x : t->symbols) found |= (x == s);
                if (!found) fail("column '" + col + "': the default of '" + f.name + "' is not one of its symbols");
                return quoted(s);
            }
            default:
                fail("column '" + col + "': a " + std::string(kind_name(t->kind)) + " default for '" + f.name +
                     "' is not supported");
        }
    }

    // ── reader-only columns: constants (docs §16, §19.3) ──

    // A reader field the file does not hold. A leaf is its default as a constant (NULL
    // when it has no default); a record selected through is NULL in every leaf below.
    void absent(const Field& f, Req& req) {
        if (req.col >= 0) { constant(f, static_cast<uint32_t>(req.col)); return; }
        const Node* rec = unwrap(f.type);
        if (rec->kind != Kind::Record)
            fail("column '" + req.path + "' is a " + kind_name(rec->kind) + ", so fields inside it cannot be selected");
        if (f.has_default && !DefaultValue(f.default_json, req.path).is_null())
            fail("column '" + req.path + "': a record default is not supported");
        null_leaves(rec, req);
    }

    void null_leaves(const Node* rec, Req& req) {
        for (auto& kv : req.kids) {
            const Field* f = nullptr;
            for (const Field& x : rec->fields)
                if (x.name == kv.first) f = &x;
            if (f == nullptr) fail("column '" + kv.second.path + "' is not in " + std::string(schema_name_));
            if (kv.second.col >= 0) {
                Field no_default = *f;
                no_default.has_default = false;
                constant(no_default, static_cast<uint32_t>(kv.second.col));
            } else {
                const Node* inner = unwrap(f->type);
                if (inner->kind != Kind::Record)
                    fail("column '" + kv.second.path + "' is a " + kind_name(inner->kind) + ", so fields inside it cannot be selected");
                null_leaves(inner, kv.second);
            }
        }
    }

    void constant(const Field& f, uint32_t col) {
        ColSpec& cs = p_.cols[col];
        const std::string& name = cs.name;
        const bool null = !f.has_default || DefaultValue(f.default_json, name).is_null();
        // A union's default is for its first branch; a NULL constant takes the value type.
        const Node* t = f.type->kind == Kind::Union ? (null ? f.type->value_branch() : f.type->branches[0]) : f.type;
        if (null && t->kind == Kind::Null) t = f.type->value_branch();
        if (!null && t->kind == Kind::Null) fail("column '" + name + "': its default is not null");
        cs.const_null = null;
        cs.nullable = cs.nullable || null;
        auto fixed = [&](DrakenType dt, const void* v, uint32_t w) {
            cs.kind = OutKind::ConstRaw; cs.type = dt; cs.width = w;
            cs.const_value.assign(static_cast<const char*>(v), w);
        };
        auto text = [&](DrakenType dt, const std::string& v) {
            cs.kind = OutKind::ConstString; cs.type = dt; cs.const_value = v;
        };
        if (t->logical == Logical::Uuid) {
            uint8_t u[16] = {0};
            if (!null) {
                const DefaultValue d(f.default_json, name);
                if (t->kind == Kind::Fixed) {
                    const std::string b = d.bytes();
                    if (b.size() != 16) fail("column '" + name + "': its default is not 16 bytes");
                    std::memcpy(u, b.data(), 16);
                } else {
                    const std::string txt = d.text();
                    if (!draken::ops::uuid_parse(txt.data(), txt.size(), u))
                        fail("column '" + name + "': its default is not a uuid");
                }
            }
            fixed(DRAKEN_UUID, u, 16);
            return;
        }
        // TIME / TIMESTAMP (microseconds) and DECIMAL constants carry their logical type
        // on the column. The engine attaches it natively; the Python edge has no
        // producer that does, and refuses them (docs §19.4).
        if (t->logical == Logical::TimeMillis || t->logical == Logical::TimeMicros ||
            t->logical == Logical::TimestampMillis || t->logical == Logical::TimestampMicros) {
            const bool ts = t->logical == Logical::TimestampMillis || t->logical == Logical::TimestampMicros;
            int64_t v = 0;
            if (!null) {
                const DefaultValue d(f.default_json, name);
                v = t->kind == Kind::Int ? d.integer(INT32_MIN, INT32_MAX) : d.integer(INT64_MIN, INT64_MAX);
                if ((t->logical == Logical::TimestampMillis || t->logical == Logical::TimeMillis) &&
                    __builtin_mul_overflow(v, int64_t(1000), &v))
                    fail("column '" + name + "': its default overflows microseconds");
            }
            fixed(ts ? DRAKEN_TIMESTAMP64 : DRAKEN_TIME64, &v, 8);
            return;
        }
        if (t->logical == Logical::Decimal) {
            const bool wide = t->precision > 18;
            __int128 v = 0;
            if (!null) {
                const std::string b = DefaultValue(f.default_json, name).bytes();
                if (t->kind == Kind::Fixed && b.size() != t->fixed_size)
                    fail("column '" + name + "': its default is not " + std::to_string(t->fixed_size) + " bytes");
                v = checked_decimal(reinterpret_cast<const uint8_t*>(b.data()), b.size(), t->precision);
            }
            cs.precision = t->precision;
            cs.scale = t->scale;
            if (wide) { fixed(DRAKEN_DECIMAL128, &v, 16); return; }
            const int64_t v64 = static_cast<int64_t>(v);
            fixed(DRAKEN_DECIMAL, &v64, 8);
            return;
        }
        if (null) {
            switch (t->kind) {
                case Kind::Boolean: { const uint8_t z = 0; fixed(DRAKEN_BOOL, &z, 1); return; }
                case Kind::Int: { const int32_t z = 0; fixed(t->logical == Logical::Date ? DRAKEN_DATE32 : DRAKEN_INT32, &z, 4); return; }
                case Kind::Long: { const int64_t z = 0; fixed(DRAKEN_INT64, &z, 8); return; }
                case Kind::Float: { const float z = 0; fixed(DRAKEN_FLOAT32, &z, 4); return; }
                case Kind::Double: { const double z = 0; fixed(DRAKEN_FLOAT64, &z, 8); return; }
                case Kind::String: case Kind::Enum: text(DRAKEN_VARCHAR, ""); return;
                case Kind::Bytes: case Kind::Fixed: text(DRAKEN_VARBINARY, ""); return;
                case Kind::Record: case Kind::Map: text(DRAKEN_NVARCHAR, ""); return;
                case Kind::Array:
                    if (is_json(t)) { text(DRAKEN_NVARCHAR, ""); return; }
                    fail("column '" + name + "' is an ARRAY not in the file; an absent ARRAY is refused (as for parquet)");
                default: fail("column '" + name + "': unexpected " + kind_name(t->kind));
            }
        }
        const DefaultValue d(f.default_json, name);
        switch (t->kind) {
            case Kind::Boolean: { const uint8_t b = d.boolean() ? 1 : 0; fixed(DRAKEN_BOOL, &b, 1); return; }
            case Kind::Int: {
                const int32_t v = static_cast<int32_t>(d.integer(INT32_MIN, INT32_MAX));
                fixed(t->logical == Logical::Date ? DRAKEN_DATE32 : DRAKEN_INT32, &v, 4);
                return;
            }
            case Kind::Long: { const int64_t v = d.integer(INT64_MIN, INT64_MAX); fixed(DRAKEN_INT64, &v, 8); return; }
            case Kind::Float: { const float v = static_cast<float>(d.real()); fixed(DRAKEN_FLOAT32, &v, 4); return; }
            case Kind::Double: { const double v = d.real(); fixed(DRAKEN_FLOAT64, &v, 8); return; }
            case Kind::String: text(DRAKEN_VARCHAR, d.text()); return;
            case Kind::Bytes: text(DRAKEN_VARBINARY, d.bytes()); return;
            case Kind::Fixed: {
                const std::string b = d.bytes();
                if (b.size() != t->fixed_size) fail("column '" + name + "': its default is not " + std::to_string(t->fixed_size) + " bytes");
                text(DRAKEN_VARBINARY, b);
                return;
            }
            case Kind::Enum: {
                const std::string s = d.text();
                bool found = false;
                for (const std::string& x : t->symbols) found |= (x == s);
                if (!found) fail("column '" + name + "': its default is not one of its symbols");
                text(DRAKEN_VARCHAR, s);
                return;
            }
            default:
                fail("column '" + name + "': a " + std::string(kind_name(t->kind)) + " default is not supported");
        }
    }

    // A value skipped with one fixed action: a varint, a length-prefixed run, or a
    // fixed number of bytes (`n`). False for anything with structure.
    enum class Simple : uint8_t { Varint, Bytes, Fixed };
    static bool simple_skip(const Node* t, Simple& k, uint32_t& n) {
        switch (t->kind) {
            case Kind::Int: case Kind::Long: case Kind::Enum: k = Simple::Varint; return true;
            case Kind::Bytes: case Kind::String: k = Simple::Bytes; return true;
            case Kind::Boolean: k = Simple::Fixed; n = 1; return true;
            case Kind::Float: k = Simple::Fixed; n = 4; return true;
            case Kind::Double: k = Simple::Fixed; n = 8; return true;
            case Kind::Fixed: k = Simple::Fixed; n = t->fixed_size; return true;
            default: return false;
        }
    }

    // Consecutive skipped varints fuse: one op skips them all.
    void skip_varints() {
        if (can_fuse(S_VARINTS)) { p_.ops.back().arg += 1; return; }
        push(Op{S_VARINTS, 0, 0, 1, 0});
    }

    void emit_skip(const Node* t) {
        Simple k;
        uint32_t n = 0;
        if (t->kind == Kind::Union && simple_skip(t->value_branch(), k, n)) {
            push(Op{k == Simple::Varint ? S_OPT_VARINT : k == Simple::Bytes ? S_OPT_BYTES : S_OPT_FIXED,
                    t->null_branch, 0, n, 0});
            return;
        }
        if (t->kind == Kind::Array && simple_skip(t->items, k, n)) {
            push(Op{k == Simple::Varint ? S_ARRAY_VARINT : k == Simple::Bytes ? S_ARRAY_BYTES : S_ARRAY_FIXED, 0, 0, n, 0});
            return;
        }
        if (t->kind == Kind::Map && simple_skip(t->values, k, n)) {
            push(Op{k == Simple::Varint ? S_MAP_VARINT : k == Simple::Bytes ? S_MAP_BYTES : S_MAP_FIXED, 0, 0, n, 0});
            return;
        }
        switch (t->kind) {
            case Kind::Null: return;
            case Kind::Boolean: skip_fixed(1); return;
            case Kind::Int:
            case Kind::Long:
            case Kind::Enum: skip_varints(); return;
            case Kind::Float: skip_fixed(4); return;
            case Kind::Double: skip_fixed(8); return;
            case Kind::Fixed: skip_fixed(t->fixed_size); return;
            case Kind::Bytes:
            case Kind::String: push(Op{S_BYTES, 0, 0, 0, 0}); return;
            case Kind::Record:
                for (const Field& f : t->fields) emit_skip(f.type);
                return;
            case Kind::Array: {
                const size_t at = open(Op{S_ARRAY, 0, 0, 0, 0});
                emit_skip(t->items);
                close(at);
                return;
            }
            case Kind::Map: {
                const size_t at = open(Op{S_MAP, 0, 0, 0, 0});
                emit_skip(t->values);
                close(at);
                return;
            }
            case Kind::Union: {
                const size_t at = open(Op{OPT, t->null_branch, 0, 0, 0});
                emit_skip(t->value_branch());
                close(at);
                return;
            }
        }
    }
};

// ── per-batch sinks ─────────────────────────────────────────────────────────

constexpr size_t pad8(size_t bytes) { return (bytes + 7) & ~size_t(7); }

struct Sink {
    const ColSpec*                     spec;
    draken::AppendBuffer<uint8_t>      data;      // fixed-width rows, or BOOL bits
    draken::AppendBuffer<DrakenStringSlot> slots; // String
    draken::AppendBuffer<uint8_t>      arena;     // String long-form payloads
    draken::AppendBuffer<uint32_t>     codes;     // Dict
    draken::AppendBuffer<int32_t>      offsets;   // Array
    draken::AppendBuffer<uint8_t>      validity;  // nullable only; starts all-valid
    uint32_t                           nulls = 0;
    uint32_t                           n = 0;     // hidden (ARRAY child): elements so far
};

class Decoder {
public:
    Decoder(const Program& p) : p_(p) {}

    // `expected_rows` is the batch's row count, known from framing before any block is
    // decoded: every per-row buffer is reserved once, at its final size, rather than
    // regrown (and recopied) block by block. A string column's byte buffer and an
    // ARRAY's element buffers cannot be sized exactly without a second pass, so they
    // are reserved from the previous batch's bytes / elements per row, plus 10%, and
    // still grow normally if this batch runs over. Capacity only — no output changes.
    void begin_batch(uint32_t expected_rows) {
        sinks_.clear();
        sinks_.resize(p_.cols.size());
        arena_per_unit_.resize(p_.cols.size(), 0.0);
        elems_per_row_.resize(p_.cols.size(), 0.0);
        for (size_t i = 0; i < sinks_.size(); ++i) {
            sinks_[i].spec = &p_.cols[i];
            if (p_.cols[i].kind == OutKind::Array) sinks_[i].offsets.push_back(0);
        }
        for (size_t i = 0; i < sinks_.size(); ++i) {
            const ColSpec& cs = p_.cols[i];
            if (cs.hidden) continue;
            reserve(i, expected_rows);
            if (cs.kind == OutKind::Array)
                reserve(cs.child, static_cast<size_t>(elems_per_row_[i] * expected_rows * kHeadroom));
        }
        rows_ = 0;
    }
    uint32_t rows() const { return rows_; }

    // Decode one block's `count` records from [p, end). The block must be consumed exactly.
    // With `starts`, each record's offset in the block is also recorded there (one per
    // record), so a second program can decode chosen records again (rows()).
    void block(const uint8_t* p, size_t n, uint32_t count, uint32_t* starts = nullptr) {
        const uint32_t base = rows_;
        const uint32_t total = base + count;
        for (Sink& s : sinks_)
            if (!s.spec->hidden) grow(s, total);
        Cursor c{p, p + n};
        const Op* ops = p_.ops.data();
        const Op* end = ops + p_.ops.size();
        if (starts == nullptr) {
            for (uint32_t r = base; r < total; ++r) run(ops, end, c, r);
        } else {
            for (uint32_t r = base; r < total; ++r) {
                starts[r - base] = static_cast<uint32_t>(c.p - p);
                run(ops, end, c, r);
            }
        }
        if (c.p != c.end) fail("a block has trailing bytes after its records (the file is corrupt)");
        rows_ = total;
    }

    // Decode the records at `spans[0..n)`, in that order, as the batch's next n rows. A
    // span was recorded by block() over a payload that already decoded cleanly, so a
    // record is read from its first byte.
    void rows(const RowSpan* spans, uint32_t n) {
        const uint32_t base = rows_;
        for (Sink& s : sinks_)
            if (!s.spec->hidden) grow(s, base + n);
        const Op* ops = p_.ops.data();
        const Op* end = ops + p_.ops.size();
        for (uint32_t r = 0; r < n; ++r) {
            Cursor c{spans[r].p, spans[r].end};
            run(ops, end, c, base + r);
        }
        rows_ = base + n;
    }

    AvroBatch finish() {
        // Learn this batch's per-row sizes for the next batch's reservations (before
        // finish_col hands the buffers to the columns).
        if (rows_ > 0) {
            for (size_t i = 0; i < sinks_.size(); ++i) {
                const Sink& sk = sinks_[i];
                const uint32_t units = p_.cols[i].hidden ? sk.n : rows_;
                if (p_.cols[i].kind == OutKind::String && units > 0)
                    arena_per_unit_[i] = static_cast<double>(sk.arena.size()) / units;
                if (p_.cols[i].kind == OutKind::Array)
                    elems_per_row_[i] = static_cast<double>(sinks_[p_.cols[i].child].n) / rows_;
            }
        }
        AvroBatch b;
        b.rows = rows_;
        b.columns.resize(p_.n_out);
        for (size_t i = 0; i < p_.n_out; ++i) finish_col(sinks_[i], rows_, b.columns[i]);
        sinks_.clear();
        return b;
    }

private:
    const Program& p_;
    std::vector<Sink> sinks_;
    uint32_t rows_ = 0;
    // Per column, learned from the previous batch: string bytes per row (or per element,
    // for an ARRAY's child) and ARRAY elements per row. Zero before the first batch.
    std::vector<double> arena_per_unit_;
    std::vector<double> elems_per_row_;
    // Where J_* ops write: the JSON column's own string arena (R_JSON renders a value
    // in place, no intermediate copy), or a J_SLOT's slot.
    draken::AppendBuffer<uint8_t>* out_ = nullptr;
    std::vector<std::vector<draken::AppendBuffer<uint8_t>>> frames_;  // J_REC_BEGIN .. J_REC_END, nested
    size_t depth_ = 0;
    std::string tmp_;                // J_DEC_*: the one piece still formatted through std::string

    static constexpr double kHeadroom = 1.1;

    // Reserve capacity for `units` rows (an output column) or elements (an ARRAY's child).
    void reserve(size_t col, size_t units) {
        Sink& s = sinks_[col];
        const ColSpec& cs = *s.spec;
        switch (cs.kind) {
            case OutKind::String:
                s.slots.reserve(units);
                s.arena.reserve(static_cast<size_t>(arena_per_unit_[col] * units * kHeadroom));
                break;
            case OutKind::Dict:  s.codes.reserve(units); break;
            case OutKind::Array: s.offsets.reserve(units + 1); break;
            case OutKind::ConstRaw:
            case OutKind::ConstString: break;
            default:
                if (cs.type == DRAKEN_BOOL) s.data.reserve(pad8((units + 7) / 8));
                else s.data.reserve(units * cs.width);
        }
        if (cs.nullable) s.validity.reserve(pad8((units + 7) / 8));
    }

    static void grow(Sink& s, uint32_t total) {
        const ColSpec& cs = *s.spec;
        switch (cs.kind) {
            case OutKind::String: s.slots.resize_uninit(total); break;
            case OutKind::Dict:   s.codes.resize_uninit(total); break;
            case OutKind::Array:  s.offsets.resize_uninit(static_cast<size_t>(total) + 1); break;
            case OutKind::ConstRaw:
            case OutKind::ConstString: break;  // one value; only validity is per row
            default:
                if (cs.type == DRAKEN_BOOL) s.data.resize_fill(pad8((total + 7) / 8), 0);
                else s.data.resize_uninit(static_cast<size_t>(total) * cs.width);
        }
        if (cs.nullable) s.validity.resize_fill(pad8((total + 7) / 8), cs.const_null ? 0x00 : 0xFF);
    }

    void set_null(uint32_t col, uint32_t r) {
        Sink& s = sinks_[col];
        s.validity[r >> 3] &= static_cast<uint8_t>(~(1u << (r & 7)));
        ++s.nulls;
        const ColSpec& cs = *s.spec;
        switch (cs.kind) {
            case OutKind::String: str_init_null(&s.slots[r]); break;
            case OutKind::Dict:   s.codes[r] = 0; break;
            case OutKind::Array:  s.offsets[r + 1] = s.offsets[r]; break;
            case OutKind::ConstRaw:
            case OutKind::ConstString: break;
            default:
                if (cs.type != DRAKEN_BOOL) std::memset(s.data.data() + static_cast<size_t>(r) * cs.width, 0, cs.width);
        }
    }

    template <typename T>
    T* at(uint32_t col, uint32_t r) { return reinterpret_cast<T*>(sinks_[col].data.data()) + r; }

    static void put_bytes(Sink& s, uint32_t r, const uint8_t* b, uint64_t n) {
        if (n <= STR_INLINE_MAX) {
            str_init_inline(&s.slots[r], b, static_cast<uint32_t>(n));
            return;
        }
        const size_t off = s.arena.size();
        if (off + n > UINT32_MAX) fail("a batch's string bytes exceed 4 GiB");
        s.arena.append(b, n);
        draken_build_string_slot(&s.slots[r], b, static_cast<uint32_t>(n), static_cast<uint32_t>(off));
    }

    // ── JSON text, written straight into out_ ──
    // A piece of known size is copied inline (rugo_text::copy_short: no libc call
    // for short pieces). A piece of bounded size claims its worst case, writes, and
    // gives back what it did not use.
    void put(const char* s, size_t n) {
        rugo_text::copy_short(reinterpret_cast<char*>(out_->extend(n)), s, n);
    }
    void put(const std::string& s) { put(s.data(), s.size()); }
    void put(char ch) { out_->push_back(static_cast<uint8_t>(ch)); }
    template <typename W>
    void put_bounded(size_t worst, W&& write) {
        char* d = reinterpret_cast<char*>(out_->extend(worst));
        char* e = write(d);
        out_->resize_uninit(out_->size() - worst + static_cast<size_t>(e - d));
    }
    void put_json_string(const uint8_t* p, uint64_t n) {
        const char* s = reinterpret_cast<const char*>(p);
        const size_t clean = rugo_text::json_scan_clean(s, 0, n);
        put_bounded(rugo_text::json_string_worst(n, clean),
                    [&](char* d) { return rugo_text::wr_json_string(d, s, n, clean); });
    }
    void put_uuid_quoted(const uint8_t* u) {
        put_bounded(38, [&](char* d) {
            d[0] = '"';
            draken::ops::uuid_format(u, d + 1);
            d[37] = '"';
            return d + 38;
        });
    }

    void b64(const uint8_t* p, uint64_t n) {
        // b64_encoded_size counts bintob64's trailing NUL, which the closing quote overwrites.
        const size_t sz = b64_encoded_size(n);
        put_bounded(sz + 1, [&](char* d) {
            d[0] = '"';
            bintob64(d + 1, p, n);
            d[sz] = '"';
            return d + sz + 1;
        });
    }

    // Skip an array's or map's blocks whose items are one simple value (`one` skips
    // it; a map item's string key is skipped first). A block given with its byte size
    // (negative count) is skipped whole.
    template <typename F>
    static void skip_items(Cursor& c, bool is_map, F&& one) {
        for (;;) {
            int64_t n = read_long(c);
            if (n == 0) return;
            if (n < 0) {
                c.p += read_length(c);
                continue;
            }
            for (int64_t i = 0; i < n; ++i) {
                if (is_map) c.p += read_length(c);
                one();
            }
        }
    }

    void run(const Op* op, const Op* end, Cursor& c, uint32_t r) {
        while (op < end) {
            switch (op->code) {
                case R_BOOL:
                    if (read_bool(c)) sinks_[op->col].data[r >> 3] |= static_cast<uint8_t>(1u << (r & 7));
                    break;
                case R_INT32:  *at<int32_t>(op->col, r) = read_int(c); break;
                case R_INT64:  *at<int64_t>(op->col, r) = read_long(c); break;
                case R_FLOAT:  *at<float>(op->col, r) = read_float(c); break;
                case R_DOUBLE: *at<double>(op->col, r) = read_double(c); break;
                case R_INT_AS_I64: *at<int64_t>(op->col, r) = read_int(c); break;
                case R_INT_AS_F32: *at<float>(op->col, r) = static_cast<float>(read_int(c)); break;
                case R_INT_AS_F64: *at<double>(op->col, r) = static_cast<double>(read_int(c)); break;
                case R_LONG_AS_F32: *at<float>(op->col, r) = static_cast<float>(read_long(c)); break;
                case R_LONG_AS_F64: *at<double>(op->col, r) = static_cast<double>(read_long(c)); break;
                case R_FLOAT_AS_F64: *at<double>(op->col, r) = static_cast<double>(read_float(c)); break;
                case R_BYTES: {
                    const uint64_t n = read_length(c);
                    put_bytes(sinks_[op->col], r, c.p, n);
                    c.p += n;
                    break;
                }
                case R_FIXED:
                    need(c, op->arg);
                    put_bytes(sinks_[op->col], r, c.p, op->arg);
                    c.p += op->arg;
                    break;
                case R_ENUM: {
                    const int32_t i = read_int(c);
                    if (i < 0 || static_cast<uint32_t>(i) >= op->arg) fail("an enum index is out of range");
                    sinks_[op->col].codes[r] = static_cast<uint32_t>(i);
                    break;
                }
                case R_ENUM_MAP: {
                    const int32_t i = read_int(c);
                    if (i < 0 || static_cast<uint32_t>(i) >= op->arg) fail("an enum index is out of range");
                    sinks_[op->col].codes[r] = p_.enum_maps[op->sub + static_cast<uint32_t>(i)];
                    break;
                }
                case R_TIME_MS: *at<int64_t>(op->col, r) = static_cast<int64_t>(read_int(c)) * 1000; break;
                case R_TS_MS: {
                    int64_t us;
                    if (__builtin_mul_overflow(read_long(c), int64_t(1000), &us))
                        fail("a timestamp-millis value overflows microseconds");
                    *at<int64_t>(op->col, r) = us;
                    break;
                }
                case R_DEC_BYTES64:
                case R_DEC_BYTES128: {
                    const uint64_t n = read_length(c);
                    const __int128 v = checked_decimal(c.p, n, op->sub);
                    if (op->code == R_DEC_BYTES128) *at<__int128>(op->col, r) = v;
                    else *at<int64_t>(op->col, r) = static_cast<int64_t>(v);
                    c.p += n;
                    break;
                }
                case R_DEC_FIXED64:
                case R_DEC_FIXED128: {
                    need(c, op->arg);
                    const __int128 v = checked_decimal(c.p, op->arg, op->sub);
                    if (op->code == R_DEC_FIXED128) *at<__int128>(op->col, r) = v;
                    else *at<int64_t>(op->col, r) = static_cast<int64_t>(v);
                    c.p += op->arg;
                    break;
                }
                case R_IPV4: {
                    const int64_t v = read_long(c);
                    if (v < 0 || v > 0xFFFFFFFFLL)
                        fail("an IPV4 value (" + std::to_string(v) + ") is outside 0..4294967295");
                    *at<uint32_t>(op->col, r) = static_cast<uint32_t>(v);
                    break;
                }
                case R_UUID_STR: {
                    const uint64_t n = read_length(c);
                    need(c, n);
                    if (!draken::ops::uuid_parse(reinterpret_cast<const char*>(c.p), n,
                                                 sinks_[op->col].data.data() + static_cast<size_t>(r) * 16u))
                        fail("a uuid value is not 8-4-4-4-12 hex digits: '" +
                             std::string(reinterpret_cast<const char*>(c.p), n < 48 ? n : 48) + "'");
                    c.p += n;
                    break;
                }
                case R_UUID_FIXED:
                    need(c, 16);
                    std::memcpy(sinks_[op->col].data.data() + static_cast<size_t>(r) * 16u, c.p, 16);
                    c.p += 16;
                    break;
                case R_ARRAY: {
                    Sink& child = sinks_[op->arg];
                    const Op* item = op + 1;
                    const Op* item_end = item + op->sub;
                    for (;;) {
                        int64_t n = read_long(c);
                        if (n == 0) break;
                        if (n < 0) { n = -n; read_long(c); }  // the byte size; items are read anyway
                        if (static_cast<uint64_t>(child.n) + static_cast<uint64_t>(n) > INT32_MAX)
                            fail("column '" + p_.cols[op->col].name + "': a batch holds more than 2^31 array elements");
                        const uint32_t to = child.n + static_cast<uint32_t>(n);
                        grow(child, to);
                        for (uint32_t e = child.n; e < to; ++e) run(item, item_end, c, e);
                        child.n = to;
                    }
                    sinks_[op->col].offsets[r + 1] = static_cast<int32_t>(child.n);
                    op += op->sub;
                    break;
                }
                case R_JSON: {
                    // Rendered at the end of the column's arena; a short value moves
                    // into its inline slot and the arena gives the bytes back.
                    Sink& s = sinks_[op->col];
                    const size_t at = s.arena.size();
                    out_ = &s.arena;
                    run(op + 1, op + 1 + op->sub, c, r);
                    const size_t n = s.arena.size() - at;
                    if (n <= STR_INLINE_MAX) {
                        str_init_inline(&s.slots[r], s.arena.data() + at, static_cast<uint32_t>(n));
                        s.arena.resize_uninit(at);
                    } else {
                        if (s.arena.size() > UINT32_MAX) fail("a batch's string bytes exceed 4 GiB");
                        draken_build_string_slot(&s.slots[r], s.arena.data() + at, static_cast<uint32_t>(n),
                                                 static_cast<uint32_t>(at));
                    }
                    op += op->sub;
                    break;
                }
                case S_VARINTS:
                    for (uint32_t k = 0; k < op->arg; ++k) skip_varint(c);
                    break;
                case S_FIXED: need(c, op->arg); c.p += op->arg; break;
                case S_BYTES: c.p += read_length(c); break;
                case S_ARRAY:
                case S_MAP: {
                    const Op* item = op + 1;
                    const Op* item_end = item + op->sub;
                    for (;;) {
                        int64_t n = read_long(c);
                        if (n == 0) break;
                        if (n < 0) {  // |n| items, then their byte size: skip them whole
                            c.p += read_length(c);
                            continue;
                        }
                        for (int64_t i = 0; i < n; ++i) {
                            if (op->code == S_MAP) c.p += read_length(c);  // the key
                            run(item, item_end, c, r);
                        }
                    }
                    op += op->sub;  // past the item program
                    break;
                }
                case S_OPT_VARINT:
                case S_OPT_BYTES:
                case S_OPT_FIXED: {
                    const int64_t b = read_long(c);
                    if (b == op->null_branch) break;
                    if (b != 1 - op->null_branch) fail("a union branch index is out of range");
                    if (op->code == S_OPT_VARINT) skip_varint(c);
                    else if (op->code == S_OPT_BYTES) c.p += read_length(c);
                    else { need(c, op->arg); c.p += op->arg; }
                    break;
                }
                case S_ARRAY_VARINT: skip_items(c, false, [&]() { skip_varint(c); }); break;
                case S_ARRAY_BYTES:  skip_items(c, false, [&]() { c.p += read_length(c); }); break;
                case S_ARRAY_FIXED: {
                    const uint32_t w = op->arg;
                    skip_items(c, false, [&]() { need(c, w); c.p += w; });
                    break;
                }
                case S_MAP_VARINT: skip_items(c, true, [&]() { skip_varint(c); }); break;
                case S_MAP_BYTES:  skip_items(c, true, [&]() { c.p += read_length(c); }); break;
                case S_MAP_FIXED: {
                    const uint32_t w = op->arg;
                    skip_items(c, true, [&]() { need(c, w); c.p += w; });
                    break;
                }
                case OPT: {
                    const int64_t b = read_long(c);
                    if (b == op->null_branch) {
                        const uint32_t* nc = p_.null_cols.data() + op->col;
                        for (uint32_t k = 0; k < op->arg; ++k) set_null(nc[k], r);
                        op += op->sub;  // past the value program
                    } else if (b != 1 - op->null_branch) {
                        fail("a union branch index is out of range");
                    }
                    break;
                }
                // ── JSON ──
                case J_LIT: put(p_.lits[op->arg]); break;
                case J_BOOL:
                    if (read_bool(c)) put("true", 4);
                    else put("false", 5);
                    break;
                case J_INT: {
                    const int64_t v = read_int(c);
                    put_bounded(20, [&](char* d) { return rugo_text::wr_int64(d, v); });
                    break;
                }
                case J_LONG: {
                    const int64_t v = read_long(c);
                    put_bounded(20, [&](char* d) { return rugo_text::wr_int64(d, v); });
                    break;
                }
                case J_FLOAT: {
                    const float v = draken::ops::fp_canon(read_float(c));
                    if (rugo_text::double_is_nan_or_inf(static_cast<double>(v))) put("null", 4);
                    else put_bounded(64, [&](char* d) { return rugo_text::wr_float(d, v); });
                    break;
                }
                case J_DOUBLE: {
                    const double v = draken::ops::fp_canon(read_double(c));
                    if (rugo_text::double_is_nan_or_inf(v)) put("null", 4);
                    else put_bounded(64, [&](char* d) { return rugo_text::wr_double(d, v); });
                    break;
                }
                case J_STR: {
                    const uint64_t n = read_length(c);
                    put_json_string(c.p, n);
                    c.p += n;
                    break;
                }
                case J_B64: {
                    const uint64_t n = read_length(c);
                    b64(c.p, n);
                    c.p += n;
                    break;
                }
                case J_FIXED_B64: need(c, op->arg); b64(c.p, op->arg); c.p += op->arg; break;
                case J_ENUM: {
                    const int32_t i = read_int(c);
                    if (i < 0 || static_cast<uint32_t>(i) >= op->col) fail("an enum index is out of range");
                    put(p_.lits[op->arg + static_cast<uint32_t>(i)]);
                    break;
                }
                case J_DATE: {
                    const int32_t v = read_int(c);
                    put_bounded(rugo_text::kDateText + 2, [&](char* d) {
                        d[0] = '"';
                        char* e = rugo_text::wr_date(d + 1, v);
                        *e++ = '"';
                        return e;
                    });
                    break;
                }
                case J_TIME_MS:
                case J_TIME_US: {
                    const int64_t v = op->code == J_TIME_MS ? read_int(c) : read_long(c);
                    const int unit = op->code == J_TIME_MS ? rugo_text::U_MS : rugo_text::U_US;
                    put_bounded(rugo_text::kTimeText + 2, [&](char* d) {
                        d[0] = '"';
                        char* e = rugo_text::wr_time(d + 1, v, unit);
                        *e++ = '"';
                        return e;
                    });
                    break;
                }
                case J_TS_MS:
                case J_TS_US: {
                    const int64_t v = read_long(c);
                    const int unit = op->code == J_TS_MS ? rugo_text::U_MS : rugo_text::U_US;
                    put_bounded(rugo_text::kTimestampText + 2, [&](char* d) {
                        d[0] = '"';
                        char* e = rugo_text::wr_timestamp(d + 1, v, unit);
                        *e++ = '"';
                        return e;
                    });
                    break;
                }
                case J_DEC_BYTES: {
                    const uint64_t n = read_length(c);
                    tmp_.clear();
                    rugo_text::fmt_decimal(tmp_, checked_decimal(c.p, n, op->col), static_cast<int>(op->sub));
                    put(tmp_);
                    c.p += n;
                    break;
                }
                case J_UUID_STR: {
                    const uint64_t n = read_length(c);
                    need(c, n);
                    uint8_t u[16];
                    if (!draken::ops::uuid_parse(reinterpret_cast<const char*>(c.p), n, u))
                        fail("a uuid value is not 8-4-4-4-12 hex digits: '" +
                             std::string(reinterpret_cast<const char*>(c.p), n < 48 ? n : 48) + "'");
                    put_uuid_quoted(u);
                    c.p += n;
                    break;
                }
                case J_UUID_FIXED:
                    need(c, 16);
                    put_uuid_quoted(c.p);
                    c.p += 16;
                    break;
                case J_DEC_FIXED:
                    need(c, op->arg);
                    tmp_.clear();
                    rugo_text::fmt_decimal(tmp_, checked_decimal(c.p, op->arg, op->col), static_cast<int>(op->sub));
                    put(tmp_);
                    c.p += op->arg;
                    break;
                case J_ARRAY:
                case J_MAP: {
                    const bool is_map = op->code == J_MAP;
                    const Op* item = op + 1;
                    const Op* item_end = item + op->sub;
                    put(is_map ? '{' : '[');
                    bool first = true;
                    for (;;) {
                        int64_t n = read_long(c);
                        if (n == 0) break;
                        if (n < 0) { n = -n; read_long(c); }  // the byte size; items are rendered anyway
                        for (int64_t i = 0; i < n; ++i) {
                            if (!first) put(',');
                            first = false;
                            if (is_map) {
                                const uint64_t kn = read_length(c);
                                put_json_string(c.p, kn);
                                c.p += kn;
                                put(':');
                            }
                            run(item, item_end, c, r);
                        }
                    }
                    put(is_map ? '}' : ']');
                    op += op->sub;
                    break;
                }
                case J_OPT: {
                    const int64_t b = read_long(c);
                    if (b == op->null_branch) {
                        put("null", 4);
                        op += op->sub;
                    } else if (b != 1 - op->null_branch) {
                        fail("a union branch index is out of range");
                    }
                    break;
                }
                case J_REC_BEGIN: {
                    if (frames_.size() <= depth_) frames_.emplace_back();
                    std::vector<draken::AppendBuffer<uint8_t>>& f = frames_[depth_++];
                    f.resize(op->arg);
                    for (draken::AppendBuffer<uint8_t>& s : f) s.clear();
                    break;
                }
                case J_SLOT: {
                    draken::AppendBuffer<uint8_t>* saved = out_;
                    out_ = &frames_[depth_ - 1][op->arg];
                    run(op + 1, op + 1 + op->sub, c, r);
                    out_ = saved;
                    op += op->sub;
                    break;
                }
                case J_REC_END: {
                    const std::vector<draken::AppendBuffer<uint8_t>>& f = frames_[depth_ - 1];
                    const int64_t* t = p_.rec_table.data() + op->arg;
                    for (uint32_t i = 0; i < op->col; ++i) {
                        put(p_.lits[static_cast<size_t>(t[2 * i])]);
                        const int64_t src = t[2 * i + 1];
                        if (src >= 0) {
                            const draken::AppendBuffer<uint8_t>& slot = f[static_cast<size_t>(src)];
                            put(reinterpret_cast<const char*>(slot.data()), slot.size());
                        } else {
                            put(p_.lits[static_cast<size_t>(~src)]);
                        }
                    }
                    put('}');
                    --depth_;
                    break;
                }
            }
            ++op;
        }
    }

    // Validity: dropped when nothing was null, else the padding bits past `n` cleared.
    static uint8_t* take_validity(Sink& s, uint32_t n) {
        if (!s.spec->nullable || (s.nulls == 0 && !s.spec->const_null)) return nullptr;
        if (n & 7) s.validity[n >> 3] &= static_cast<uint8_t>((1u << (n & 7)) - 1);
        return s.validity.release();
    }

    static uint32_t* zero_codes(uint32_t n) {
        auto* z = static_cast<uint32_t*>(draken_calloc(n ? n : 1, sizeof(uint32_t)));
        if (z == nullptr) throw std::bad_alloc();
        return z;
    }

    void finish_col(Sink& s, uint32_t n, AvroColumn& out) {
        const ColSpec& cs = *s.spec;
        out.kind = cs.kind;
        out.type = cs.type;
        out.length = n;
        out.precision = cs.precision;
        out.scale = cs.scale;
        out.validity = take_validity(s, n);
        switch (cs.kind) {
            case OutKind::String:
                out.slots = s.slots.release();
                out.arena_len = s.arena.size();
                out.arena = s.arena.release();
                break;
            case OutKind::Dict: {
                const auto& sym = *cs.symbols;
                draken::AppendBuffer<DrakenStringSlot> dslots;
                draken::AppendBuffer<uint8_t> darena;
                dslots.resize_uninit(sym.size());
                for (size_t i = 0; i < sym.size(); ++i) {
                    const uint8_t* b = reinterpret_cast<const uint8_t*>(sym[i].data());
                    const uint32_t len = static_cast<uint32_t>(sym[i].size());
                    if (len <= STR_INLINE_MAX) { str_init_inline(&dslots[i], b, len); continue; }
                    const uint32_t off = static_cast<uint32_t>(darena.size());
                    darena.append(b, len);
                    draken_build_string_slot(&dslots[i], b, len, off);
                }
                out.dict_len = static_cast<uint32_t>(sym.size());
                out.slots = dslots.release();
                out.arena_len = darena.size();
                out.arena = darena.release();
                out.codes = s.codes.release();
                break;
            }
            case OutKind::Array: {
                Sink& ch = sinks_[cs.child];
                out.offsets = s.offsets.release();
                out.child_type = ch.spec->type;
                out.child_length = ch.n;
                if (ch.spec->kind == OutKind::Array) {
                    // An array of arrays: the child is a whole Array column of its own.
                    out.child_col = std::make_unique<AvroColumn>();
                    finish_col(ch, ch.n, *out.child_col);
                    break;
                }
                out.child_validity = take_validity(ch, ch.n);
                if (ch.spec->kind == OutKind::String) {
                    out.slots = ch.slots.release();
                    out.arena_len = ch.arena.size();
                    out.arena = ch.arena.release();
                } else {
                    out.data = ch.data.release();
                }
                break;
            }
            case OutKind::ConstRaw: {
                // One value, positions all 0 (CLAUDE.md §11).
                auto* v = static_cast<uint8_t*>(draken_calloc(16, 1));
                if (v == nullptr) throw std::bad_alloc();
                std::memcpy(v, cs.const_value.data(), cs.const_value.size());
                if (cs.type == DRAKEN_BOOL) v[0] = v[0] ? 1 : 0;  // bit 0 of the packed value
                out.data = v;
                out.codes = zero_codes(n);
                break;
            }
            case OutKind::ConstString: {
                draken::AppendBuffer<DrakenStringSlot> slot;
                draken::AppendBuffer<uint8_t> arena;
                slot.resize_uninit(1);
                const auto* b = reinterpret_cast<const uint8_t*>(cs.const_value.data());
                const uint32_t len = static_cast<uint32_t>(cs.const_value.size());
                if (len <= STR_INLINE_MAX) str_init_inline(&slot[0], b, len);
                else { arena.append(b, len); draken_build_string_slot(&slot[0], b, len, 0); }
                out.slots = slot.release();
                out.arena_len = arena.size();
                out.arena = arena.release();
                out.codes = zero_codes(n);
                break;
            }
            default:
                out.data = s.data.release();
        }
    }
};

// Whether every value of this type takes at least one byte. Ends: the schema parser
// refuses recursive types.
bool takes_bytes(const Node* t) {
    if (t->kind == Kind::Null) return false;
    if (t->kind == Kind::Fixed) return t->fixed_size > 0;
    if (t->kind != Kind::Record) return true;
    return std::any_of(t->fields.begin(), t->fields.end(), [](const Field& f) { return takes_bytes(f.type); });
}

void parse_columns(const std::vector<std::string>& columns, Req& root, Program& p) {
    for (size_t i = 0; i < columns.size(); ++i) {
        const std::string& path = columns[i];
        if (path.empty()) fail("an empty column name");
        Req* node = &root;
        size_t start = 0;
        for (;;) {
            const size_t dot = path.find('.', start);
            const std::string part = path.substr(start, dot == std::string::npos ? std::string::npos : dot - start);
            if (part.empty()) fail("column '" + path + "' has an empty path segment");
            node = &node->kids[part];
            node->path = path.substr(0, dot);
            if (dot == std::string::npos) break;
            start = dot + 1;
        }
        if (node->col >= 0) fail("column '" + path + "' is selected twice");
        node->col = static_cast<int>(i);
        ColSpec cs;
        cs.name = path;
        p.cols.push_back(std::move(cs));
    }
    p.n_out = columns.size();
}

}  // namespace

void read_avro_header(const uint8_t* data, size_t size, AvroRead& out) {
    Header h = read_header(data, size);
    out.schema_json = std::move(h.schema_json);
    out.metadata = std::move(h.metadata);
}

// ── AvroFile ────────────────────────────────────────────────────────────────

struct AvroFile::Impl {
    const uint8_t* data;
    size_t size;
    Header header;
    Schema writer;
    Schema reader;
    std::vector<std::string> names;
    Program prog;
    bool count_only = false;   // no columns: rows come from the block headers alone
    bool has_reader = false;   // `reader` holds a reader schema
    bool records_take_bytes = false;   // takes_bytes(writer.root())
    // split(): the two-pass programs - pass 1's columns, then every other column.
    std::unique_ptr<Program> prog1;
    std::unique_ptr<Program> prog2;
    std::vector<std::string> names1;
    std::vector<std::string> names2;

    void compile(const std::vector<std::string>& columns, Program& p) const {
        Req req;
        parse_columns(columns, req, p);
        Compiler(p, has_reader ? "the reader schema" : "the file's schema")
            .compile_root(writer.root(), has_reader ? reader.root() : writer.root(), req);
    }

    // The framing pass (batches()), run once.
    mutable std::once_flag framed;
    mutable std::vector<Block> blocks;
    mutable std::vector<AvroBatchRange> ranges;

    void frame() const {
        BlockReader reader(data, size, header);
        Block b;
        AvroBatchRange cur;
        while (reader.next(b)) {
            if (b.count > static_cast<int64_t>(UINT32_MAX)) fail("a block holds more than 2^32 records");
            const uint32_t count = static_cast<uint32_t>(b.count);
            if (count == 0) continue;
            if (blocks.size() >= UINT32_MAX) fail("a file holds more than 2^32 blocks");
            if (cur.rows > 0 && static_cast<uint64_t>(cur.rows) + count > kBatchRows) {
                ranges.push_back(cur);
                cur = AvroBatchRange{static_cast<uint32_t>(blocks.size()), 0, 0};
            }
            if (cur.block_count == 0) cur.first_block = static_cast<uint32_t>(blocks.size());
            blocks.push_back(b);
            cur.block_count += 1;
            cur.rows += count;
        }
        if (cur.rows > 0) ranges.push_back(cur);
    }
};

AvroFile::AvroFile(const uint8_t* data, size_t size, const std::vector<std::string>& columns,
                   bool all_columns, const std::string& reader_schema_json)
    : impl_(std::make_unique<Impl>()) {
    Impl& m = *impl_;
    m.data = data;
    m.size = size;
    m.header = read_header(data, size);
    m.writer = Schema::parse(m.header.schema_json.data(), m.header.schema_json.size());
    if (!reader_schema_json.empty()) m.reader = Schema::parse(reader_schema_json.data(), reader_schema_json.size());
    m.has_reader = !reader_schema_json.empty();
    m.records_take_bytes = takes_bytes(m.writer.root());
    const Node* r = reader_schema_json.empty() ? m.writer.root() : m.reader.root();

    m.names = columns;
    if (all_columns) {
        if (!columns.empty()) fail("pass either columns or all_columns, not both");
        for (const Field& f : r->fields) m.names.push_back(f.name);
    }
    m.count_only = m.names.empty();
    m.compile(m.names, m.prog);
}

void AvroFile::split(const std::vector<std::string>& pass1) {
    Impl& m = *impl_;
    if (m.prog1) fail("split() was already called");
    if (pass1.empty()) fail("split() needs at least one pass-1 column");
    for (const std::string& name : pass1)
        if (std::find(m.names.begin(), m.names.end(), name) == m.names.end())
            fail("split(): '" + name + "' is not one of the file's columns");
    m.names1 = pass1;
    for (const std::string& name : m.names)
        if (std::find(pass1.begin(), pass1.end(), name) == pass1.end()) m.names2.push_back(name);
    m.prog1 = std::make_unique<Program>();
    m.compile(m.names1, *m.prog1);
    m.prog2 = std::make_unique<Program>();
    if (!m.names2.empty()) m.compile(m.names2, *m.prog2);
}

const std::vector<std::string>& AvroFile::pass2_columns() const {
    if (!impl_->prog1) fail("pass2_columns() needs split()");
    return impl_->names2;
}

AvroFile::~AvroFile() = default;

const std::string& AvroFile::schema_json() const { return impl_->header.schema_json; }
bool AvroFile::writer_fields_have_ids() const {
    const Node* root = impl_->writer.root();
    if (root->fields.empty()) return false;
    for (const Field& f : root->fields)
        if (f.field_id < 0) return false;
    return true;
}
const std::vector<std::pair<std::string, std::string>>& AvroFile::metadata() const { return impl_->header.metadata; }
const std::vector<std::string>& AvroFile::column_names() const { return impl_->names; }

std::vector<AvroColumnType> AvroFile::column_types() const {
    const Program& p = impl_->prog;
    std::vector<AvroColumnType> out(p.n_out);
    for (size_t i = 0; i < p.n_out; ++i) {
        const ColSpec& cs = p.cols[i];
        AvroColumnType& t = out[i];
        t.type = cs.type;
        if (cs.type == DRAKEN_TIMESTAMP64) t.logical_kind = 1;
        else if (cs.type == DRAKEN_TIME64) t.logical_kind = 2;
        else if (cs.kind == OutKind::Ipv4) t.logical_kind = 5;
        else if (cs.type == DRAKEN_DECIMAL || cs.type == DRAKEN_DECIMAL128) {
            t.logical_kind = 3;
            t.precision = cs.precision;
            t.scale = cs.scale;
        }
        if (cs.kind == OutKind::Array) {
            const ColSpec* inner = &p.cols[cs.child];
            t.array_depth = 1;
            while (inner->kind == OutKind::Array) {
                inner = &p.cols[inner->child];
                ++t.array_depth;
            }
            t.child_type = inner->type;
        }
    }
    return out;
}

const std::vector<AvroBatchRange>& AvroFile::batches() const {
    std::call_once(impl_->framed, [this]() { impl_->frame(); });
    return impl_->ranges;
}

struct AvroFile::Worker::Impl {
    const AvroFile::Impl& file;
    Decoder dec;
    BlockDecoder codec;   // the codec's decompressor + scratch, reused across blocks
    // Two-pass (split files only): pass 1's and pass 2's decoders, and where each record
    // of the last pass-1 batch is - its block (file index) and offset in that block's
    // payload. Nothing decompressed is kept: pass 2 decompresses again the blocks it
    // needs (measured: holding a batch's blocks cost ~20% on every batch).
    std::unique_ptr<Decoder> dec1;
    std::unique_ptr<Decoder> dec2;
    AvroBatchRange last;
    std::vector<uint32_t> block_of;   // per record of `last`
    std::vector<uint32_t> offset;     // per record of `last`
    std::vector<RowSpan> spans;       // pass 2 scratch
    explicit Impl(const AvroFile::Impl& f) : file(f), dec(f.prog) {
        if (f.prog1) {
            dec1 = std::make_unique<Decoder>(*f.prog1);
            dec2 = std::make_unique<Decoder>(*f.prog2);
        }
    }

    // A block's payload, its record count checked against the bytes that must hold the
    // records. Callers size nothing by the batch's rows before its first payload(): only a
    // batch of one block can exceed kBatchRows, so that check bounds every allocation.
    std::pair<const uint8_t*, size_t> payload(const Block& b) {
        const auto out = codec.payload(b, file.header.codec);
        if (file.records_take_bytes && static_cast<uint64_t>(b.count) > out.second)
            fail("a block declares " + std::to_string(b.count) + " records but holds " +
                 std::to_string(out.second) + " bytes (the file is corrupt)");
        return out;
    }
};

AvroFile::Worker::Worker(const AvroFile& file) : impl_(std::make_unique<Impl>(*file.impl_)) {}
AvroFile::Worker::~Worker() = default;

AvroBatch AvroFile::Worker::decode(const AvroBatchRange& range) {
    Impl& w = *impl_;
    if (w.file.count_only) {
        AvroBatch b;
        b.rows = range.rows;
        return b;
    }
    for (uint32_t i = range.first_block; i < range.first_block + range.block_count; ++i) {
        const Block& b = w.file.blocks[i];
        const auto payload = w.payload(b);
        if (i == range.first_block) w.dec.begin_batch(range.rows);
        w.dec.block(payload.first, payload.second, static_cast<uint32_t>(b.count));
    }
    return w.dec.finish();
}

AvroBatch AvroFile::Worker::decode_pass1(const AvroBatchRange& range) {
    Impl& w = *impl_;
    if (!w.dec1) fail("decode_pass1() needs a split() file");
    w.last = range;
    uint32_t at = 0;
    for (uint32_t k = 0; k < range.block_count; ++k) {
        const uint32_t bi = range.first_block + k;
        const Block& b = w.file.blocks[bi];
        const uint32_t count = static_cast<uint32_t>(b.count);
        const auto payload = w.payload(b);
        if (k == 0) {
            w.dec1->begin_batch(range.rows);
            w.block_of.resize(range.rows);
            w.offset.resize(range.rows);
        }
        w.dec1->block(payload.first, payload.second, count, w.offset.data() + at);
        std::fill(w.block_of.begin() + at, w.block_of.begin() + at + count, bi);
        at += count;
    }
    return w.dec1->finish();
}

AvroBatch AvroFile::Worker::decode_pass2(const uint32_t* rows, uint32_t n) {
    Impl& w = *impl_;
    if (!w.dec2) fail("decode_pass2() needs a split() file");
    if (w.file.names2.empty()) fail("decode_pass2(): every column was decoded in pass 1");
    const size_t limit = w.block_of.size();
    for (uint32_t i = 0; i < n; ++i) {
        if (rows[i] >= limit) fail("decode_pass2(): a row is outside the last pass-1 batch");
        if (i > 0 && rows[i] <= rows[i - 1]) fail("decode_pass2(): rows must be strictly ascending");
    }
    w.dec2->begin_batch(n);
    // A block's survivors are consecutive in `rows`: decompress each such block once.
    for (uint32_t i = 0; i < n;) {
        const uint32_t bi = w.block_of[rows[i]];
        const auto payload = w.codec.payload(w.file.blocks[bi], w.file.header.codec);
        const uint8_t* end = payload.first + payload.second;
        w.spans.clear();
        for (; i < n && w.block_of[rows[i]] == bi; ++i)
            w.spans.push_back(RowSpan{payload.first + w.offset[rows[i]], end});
        w.dec2->rows(w.spans.data(), static_cast<uint32_t>(w.spans.size()));
    }
    return w.dec2->finish();
}

uint32_t AvroFile::blocks_with(const AvroBatchRange& range, const uint32_t* rows, uint32_t n) const {
    const Impl& m = *impl_;
    uint32_t touched = 0;
    uint32_t k = 0;                        // block within the range
    uint64_t block_end = range.block_count ? static_cast<uint64_t>(m.blocks[range.first_block].count) : 0;
    uint32_t counted = UINT32_MAX;         // the last block counted
    for (uint32_t i = 0; i < n; ++i) {
        if (rows[i] >= range.rows) fail("blocks_with(): a row is outside the batch");
        if (i > 0 && rows[i] <= rows[i - 1]) fail("blocks_with(): rows must be strictly ascending");
        while (rows[i] >= block_end) {
            ++k;
            block_end += static_cast<uint64_t>(m.blocks[range.first_block + k].count);
        }
        if (k != counted) { ++touched; counted = k; }
    }
    return touched;
}

void read_avro_buffer(const uint8_t* data, size_t size, const std::vector<std::string>& columns,
                      bool all_columns, const std::string& reader_schema_json, size_t max_threads,
                      AvroRead& out) {
    const AvroFile file(data, size, columns, all_columns, reader_schema_json);
    out.schema_json = file.schema_json();
    out.metadata = file.metadata();
    out.column_names = file.column_names();
    const std::vector<AvroBatchRange>& ranges = file.batches();
    out.batches.clear();
    out.batches.resize(ranges.size());

    const size_t hw = std::max<size_t>(1, draken_host_cpus());
    const size_t threads = std::min(max_threads ? max_threads : hw, ranges.size());
    if (threads <= 1) {
        AvroFile::Worker worker(file);
        for (size_t i = 0; i < ranges.size(); ++i) out.batches[i] = worker.decode(ranges[i]);
        return;
    }
    // Batches are independent: each thread claims the next one and decodes it with its
    // own Worker. Results land at their batch's index, so the file order is kept. The
    // first failure is rethrown once every thread has stopped.
    std::atomic<size_t> next{0};
    std::atomic<bool> failed{false};
    std::exception_ptr error;
    std::mutex error_mtx;
    std::vector<std::thread> pool;
    pool.reserve(threads);
    for (size_t t = 0; t < threads; ++t) {
        pool.emplace_back([&]() {
            try {
                AvroFile::Worker worker(file);
                for (size_t i = next.fetch_add(1); i < ranges.size() && !failed.load(); i = next.fetch_add(1))
                    out.batches[i] = worker.decode(ranges[i]);
            } catch (...) {
                std::lock_guard<std::mutex> lock(error_mtx);
                if (!error) error = std::current_exception();
                failed.store(true);
            }
        });
    }
    for (auto& th : pool) th.join();
    if (error) std::rethrow_exception(error);
}

}  // namespace rugo::avro
