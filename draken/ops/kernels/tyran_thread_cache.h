#pragma once
// draken/ops/kernels/tyran_thread_cache.h — each worker thread's decoded tyran
// programs, kept across kernel calls.
//
// The RLIKE and REGEXP_* kernels are called once per morsel with the same
// plan-time blob. Decoding it and building a Matcher on every call threw away
// the Matcher's lazy DFAs, so every morsel relearned them. The bind-time ctx is
// shared by every worker and a Matcher is not thread-safe, so the decoded state
// lives per thread, as function_numeric.cpp's rng does.
//
// An entry is found by the blob's exact bytes, never its address: a plan's blob
// can be freed and another allocated at the same address.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>

#include "tyran/literal_program.h"
#include "tyran/matcher.h"
#include "tyran/program.h"
#include "tyran/table_walk.h"

namespace draken_tyran {

struct Compiled {
    std::string blob;
    tyran::Program program;
    tyran::table::DfaProgram dfa{};                    // Tier::kTable
    tyran::literal_program::LikeProgram literal{};     // Tier::kLiteralProgram
    std::unique_ptr<tyran::Matcher> matcher;           // every other tier; borrows `program`
};

// shortcut: four entries a thread, replaced round-robin; a query applying more
// than four patterns in one expression relearns per call. Size it from a real one.
inline constexpr size_t kThreadEntries = 4;

struct ThreadCache {
    std::array<std::unique_ptr<Compiled>, kThreadEntries> entries;
    size_t victim = 0;
};

inline ThreadCache& thread_cache() {
    static thread_local ThreadCache cache;
    return cache;
}

// This thread's decoded program for `blob`, decoded on first sight. nullptr when
// the blob does not decode (plan/kernel format drift). Throws std::bad_alloc.
inline Compiled* thread_program(const uint8_t* blob, size_t len) {
    ThreadCache& cache = thread_cache();
    for (const auto& e : cache.entries)
        if (e && e->blob.size() == len && std::memcmp(e->blob.data(), blob, len) == 0) return e.get();

    auto c = std::make_unique<Compiled>();
    c->blob.assign(reinterpret_cast<const char*>(blob), len);
    std::string error;
    if (!tyran::decode(blob, len, c->program, error)) return nullptr;
    const auto* walk = reinterpret_cast<const uint8_t*>(c->program.walk.data());
    if (c->program.tier == tyran::Tier::kTable) {
        if (!tyran::table::decode(walk, c->program.walk.size(), &c->dfa)) return nullptr;
    } else if (c->program.tier == tyran::Tier::kLiteralProgram) {
        if (!tyran::literal_program::decode(walk, c->program.walk.size(), &c->literal)) return nullptr;
    } else {
        c->matcher = std::make_unique<tyran::Matcher>(c->program);
    }
    std::unique_ptr<Compiled>& slot = cache.entries[cache.victim];
    cache.victim = (cache.victim + 1) % kThreadEntries;
    slot = std::move(c);
    return slot.get();
}

// Drops `c` after a call that threw while using it: its Matcher may have been
// left part-way through growing a cache, so it is not reused.
inline void forget(const Compiled* c) {
    for (auto& e : thread_cache().entries)
        if (e.get() == c) e.reset();
}

} // namespace draken_tyran
