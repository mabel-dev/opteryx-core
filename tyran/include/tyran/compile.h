#pragma once
// tyran compiler — pattern (and optional replacement template) to program blob.
//
// Compile half: plan time only. RE2's PARSER turns the pattern into a syntax
// tree; nothing of RE2 executes a match. This header exposes no RE2 type.

#include <string>
#include <string_view>
#include <vector>

namespace tyran {

// Compiles `pattern` to a serialized Program. `replacement` is the REGEXP_REPLACE
// template (\0-\9 group references, \\ for a backslash), or null for none.
// Returns false with a user-facing `error` when the pattern or template is refused.
bool compile(std::string_view pattern, const std::string_view* replacement, std::string& blob,
             std::string& error);

// As compile, with no replacement, for a program that only answers "does it
// match?" (RLIKE): it may use the match-only tiers (Tier::kTable,
// Tier::kLiteralProgram), whose matcher cannot report where a match is.
bool compile_for_match(std::string_view pattern, std::string& blob, std::string& error);

// Compiles up to 31 patterns into ONE byte-DFA (set_walk.h, blob version 4)
// whose walk of a subject answers which of them match the WHOLE subject, as a
// bitmask (bit i = patterns[i]). Every pattern is anchored at both ends, with
// or without `^`/`$`. Refused, with a user-facing `error`, when a pattern is
// invalid, uses what the table tier cannot (other assertions, case folding),
// or the set needs more than set::kMaxSetStates states.
bool compile_set(const std::vector<std::string_view>& patterns, std::string& blob,
                 std::string& error);

} // namespace tyran
