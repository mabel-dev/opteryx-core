#include "_parquet_column_wrap.hpp"

// Producer surface (definitions resolved at load via RTLD_GLOBAL from draken_native.so —
// rugo/__init__.py imports draken first for exactly this reason):
#include "vectors/_vector_bridge.h"  // draken_vector_own_raw/_string/_decimal/_decimal128

namespace rugo::_parquet {

// Wrap materialized buffers into an owned Draken Vector (creates a Python object — GIL).
PyObject* wrap_parquet_column(MaterializedColumn& mc) {
    switch (mc.type) {
        case DRAKEN_VARCHAR:
        case DRAKEN_VARBINARY:
            return draken_vector_own_string((DrakenStringSlot*)mc.data, mc.arena, mc.arena_len,
                                            mc.validity, mc.length, mc.type);
        // The DECIMAL precision/scale live on the Vector's owner, not in the frozen
        // DrakenVector, so they are attached at construction.
        case DRAKEN_DECIMAL:
            return draken_vector_own_decimal(mc.data, mc.validity, mc.length,
                                             mc.precision, mc.scale);
        case DRAKEN_DECIMAL128:
            return draken_vector_own_decimal128(mc.data, mc.validity, mc.length,
                                                mc.precision, mc.scale);
        // VECTOR_FP16's dimension lives on the owner too (LogicalKind 4 = VECTOR).
        case DRAKEN_VECTOR_FP16:
            return draken_vector_own_raw_logical(mc.data, mc.validity, mc.length, mc.type,
                                                 4, 0, 0, 0, 0, mc.dimension);
        default:
            return draken_vector_own_raw(mc.data, mc.validity, mc.length, mc.type);
    }
}

PyObject* wrap_parquet_array(MaterializedArray& ma) {
    const int32_t D = ma.depth;
    MaterializedColumn& lf = ma.leaf;
    PyObject* cur;
    // The own_array* bridges take their buffers unconditionally, so each is
    // forgotten here the moment it is passed.
    if (lf.type == DRAKEN_VARCHAR || lf.type == DRAKEN_VARBINARY)
        cur = draken_vector_own_array(ma.offsets[D], (DrakenStringSlot*)lf.data, lf.arena,
                                      lf.arena_len, lf.length, lf.type, lf.validity,
                                      ma.validity[D], ma.length[D]);
    else
        cur = draken_vector_own_array_numeric(ma.offsets[D], lf.data, lf.validity, lf.length,
                                              lf.type, ma.validity[D], ma.length[D]);
    lf = MaterializedColumn{};
    ma.offsets[D] = nullptr;
    ma.validity[D] = nullptr;
    for (int32_t k = D - 1; k >= 1; --k) {
        if (cur == nullptr) break;
        PyObject* parent = draken_vector_own_array_child(ma.offsets[k], cur, ma.validity[k],
                                                         ma.length[k]);
        ma.offsets[k] = nullptr;
        ma.validity[k] = nullptr;
        Py_DECREF(cur);  // the moved-from husk
        cur = parent;
    }
    release_materialized_array(ma);  // whatever a failure left unconsumed
    return cur;
}

PyObject* wrap_prematerialized(rugo::PreMaterialized& pm) {
    pm.valid = false;
    return wrap_parquet_column(pm.mc);
}

}  // namespace rugo::_parquet
