// parquet_field_names.hpp — a parquet file's columns, called what the TABLE calls them.
//
// An Iceberg column is its field id. Renaming one changes the table's schema and no file,
// and a name given up can be given to another column, so a file's own names say nothing
// about which column of the table it holds. The scan finds columns by name throughout
// (gate, pruning, page index, decode), so the file is made to agree with the table once,
// here, where its footer joins the scan: a copy of the parsed footer with its top-level
// columns renamed. A file whose names already agree, which is nearly every one, keeps the
// shared footer and costs one lookup per column.
#pragma once

#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "engine/parquet_footer_map.hpp"

struct ParquetFieldNames {
    std::unordered_map<int32_t, std::string> names;     // the table's: field id -> name
    // The table's `schema.name-mapping.default`, for a file written without field ids:
    // name in the file -> field id. Empty when the table has none.
    std::unordered_map<std::string, int32_t> mapping;
    // The columns the table declares VECTOR(n) and stores as LIST<FLOAT>: name -> n.
    std::unordered_map<std::string, int32_t> vectors;
};

namespace parquet_field_names_detail {

inline size_t leaves(const SchemaElement& e) {
    if (e.children.empty()) return 1;
    size_t n = 0;
    for (const SchemaElement& c : e.children) n += leaves(c);
    return n;
}

// Replace the first `was` bytes of a path (the top-level column's name) with `name`.
inline void rename_path(std::string& path, size_t was, const std::string& name) {
    path.replace(0, was, name);
}

inline void rename_element(SchemaElement& e, size_t was, const std::string& name) {
    if (!e.full_name.empty()) rename_path(e.full_name, was, name);
    for (SchemaElement& c : e.children) rename_element(c, was, name);
}

}  // namespace parquet_field_names_detail

// `footer` with its columns named as `table` names them. A column of the file that is not
// the table's column of that name (it was dropped, or renamed and the name reused) is
// called something no column can be, so that the scan finds the column absent: NULL, as
// the rows of a file written before a column was added are.
inline ParquetFooterRef named_by_field_id(const ParquetFooterRef& footer, const ParquetFieldNames& table) {
    using namespace parquet_field_names_detail;
    const std::vector<SchemaElement>& schema = footer->schema;
    bool agrees = true;
    for (const SchemaElement& e : schema) {
        auto named = table.names.find(e.field_id);
        agrees = agrees && named != table.names.end() && named->second == e.name;
    }
    if (agrees) return footer;

    bool has_ids = false;
    for (const SchemaElement& e : schema) has_ids = has_ids || e.field_id >= 0;

    std::vector<std::string> wanted(schema.size());
    std::vector<bool> found(schema.size(), false);
    std::unordered_set<std::string> taken;
    for (size_t i = 0; i < schema.size(); ++i) {
        int32_t id = schema[i].field_id;
        if (!has_ids) {
            auto mapped = table.mapping.find(schema[i].name);
            if (mapped != table.mapping.end()) id = mapped->second;
        }
        auto named = table.names.find(id);
        if (id < 0 || named == table.names.end()) continue;
        if (!taken.insert(named->second).second)
            throw std::runtime_error("parquet file: two columns have the field id " + std::to_string(id));
        wanted[i] = named->second;
        found[i] = true;
    }

    std::unordered_set<std::string> table_names;
    for (const auto& named : table.names) table_names.insert(named.second);
    bool changed = false;
    for (size_t i = 0; i < schema.size(); ++i) {
        const std::string& name = schema[i].name;
        if (!found[i]) {
            // Nothing says which column this is: no id in the file, no mapping in the table.
            const bool unknown = schema[i].field_id < 0 && (has_ids || table.mapping.empty());
            const bool stands = table_names.count(name) == 0 || (unknown && taken.count(name) == 0);
            wanted[i] = stands ? name : std::string(1, '\0') + std::to_string(i);
        }
        changed = changed || wanted[i] != name;
    }
    if (!changed) return footer;

    auto renamed = std::make_shared<FileStats>(*footer);
    if (renamed->schema_columns.size() != schema.size())
        throw std::runtime_error("parquet file: its schema has columns this reader does not describe");
    size_t first = 0;
    for (size_t i = 0; i < schema.size(); ++i) {
        const size_t was = schema[i].name.size();
        const size_t end = first + leaves(schema[i]);
        SchemaElement& e = renamed->schema[i];
        rename_element(e, was, wanted[i]);
        e.name = wanted[i];
        renamed->schema_columns[i].name = wanted[i];
        // A row group's chunks are the schema's leaves, in order.
        for (RowGroupStats& rg : renamed->row_groups) {
            if (end > rg.columns.size())
                throw std::runtime_error("parquet file: a row group has fewer columns than its schema");
            for (size_t c = first; c < end; ++c) rename_path(rg.columns[c].name, was, wanted[i]);
        }
        first = end;
    }
    return renamed;
}

// `footer`, its columns named as the table names them, with each LIST<FLOAT> column that
// the table declares a vector said to be one. A column of any other type is left as it is,
// for the scan's gate to refuse.
inline ParquetFooterRef name_by_field_id(const ParquetFooterRef& footer, const ParquetFieldNames& table) {
    using namespace parquet_field_names_detail;
    ParquetFooterRef named = named_by_field_id(footer, table);
    if (table.vectors.empty()) return named;
    std::shared_ptr<FileStats> typed;
    size_t first = 0;
    for (size_t i = 0; i < named->schema.size(); ++i) {
        const size_t leaf = first;
        first += leaves(named->schema[i]);
        auto vector = table.vectors.find(named->schema[i].name);
        if (vector == table.vectors.end() || first != leaf + 1) continue;
        const std::string type = "vector_fp16(" + std::to_string(vector->second) + ")";
        for (size_t g = 0; g < named->row_groups.size(); ++g) {
            const std::vector<ColumnStats>& columns = named->row_groups[g].columns;
            if (leaf >= columns.size() || columns[leaf].physical_type != "float32" ||
                columns[leaf].logical_type != "array<float32>")
                continue;
            if (!typed) typed = std::make_shared<FileStats>(*named);
            typed->row_groups[g].columns[leaf].logical_type = type;
            if (i < typed->schema_columns.size()) typed->schema_columns[i].logical_type = type;
        }
    }
    return typed ? ParquetFooterRef(typed) : named;
}
