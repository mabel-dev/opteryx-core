#pragma once
// rugo/src/vortex/fetch.hpp — ranged reads of remote Vortex files (docs/VORTEX_FORMAT_PROPOSAL.md
// §9.17 R3): byte ranges of objects, coalesced per object and issued as one batch of range GETs
// on the calling thread's HttpClient. Built only with RUGO_ENABLE_HTTP (opteryx_core); the
// standalone rugo wheel reads local files only.

#ifdef RUGO_ENABLE_HTTP

#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "../_range_coalesce.hpp"
#include "flatbuf.hpp"   // fail()
#include "http_client.hpp"

namespace rugo::vortex {

// How a scan reaches its remote files: the one credential every GET carries and the range coalescer's bounds (rugo::coalesce_ranges).
struct RemoteAccess {
    RequestAuth auth;
    double waste_ratio = 0.10;
    int64_t max_bytes = 0;
    int64_t gap_bytes = 0;
};

// One byte range of one object. `name` is what an error names: the scan's path, never the URL,
// which may carry a signature (GCS_SIGN_URLS).
struct RangeRead {
    const std::string* url;
    const std::string* name;
    const std::string* version;   // HttpClient::get's `version`
    uint64_t start, end;   // [start, end)
};

// Fetched bytes: range i's bytes are buffers[at[i].first].data() + at[i].second.
struct Fetched {
    std::vector<std::vector<uint8_t>> buffers;
    std::vector<std::pair<size_t, uint64_t>> at;
    const uint8_t* bytes(size_t i) const { return buffers[at[i].first].data() + at[i].second; }
};

inline HttpClient& vortex_http_client() {
    thread_local HttpClient client;   // its own CURLM and connection cache per thread
    return client;
}

// Every range of `reads`, coalesced per object and fetched in one batch. Throws, naming the
// object, when a response is not exactly the bytes asked for (a server that ignores Range included).
inline Fetched fetch_ranges(const std::vector<RangeRead>& reads, const RemoteAccess& access) {
    // ranges grouped by object, in first-seen order
    std::vector<const std::string*> urls;
    std::vector<std::vector<CoalesceExtent>> extents;
    std::map<const std::string*, size_t> object_of;
    for (size_t i = 0; i < reads.size(); ++i) {
        const RangeRead& r = reads[i];
        if (r.end <= r.start) fail("an empty range read of " + *r.name);
        auto [it, fresh] = object_of.emplace(r.url, urls.size());
        if (fresh) { urls.push_back(r.url); extents.emplace_back(); }
        extents[it->second].push_back(CoalesceExtent{static_cast<int64_t>(r.start), static_cast<int64_t>(r.end), i});
    }
    std::vector<std::pair<std::string, std::map<std::string, std::string>>> requests;
    std::vector<CoalesceGroup> groups;
    std::vector<const std::string*> group_name;
    std::vector<std::string> versions;
    for (size_t o = 0; o < urls.size(); ++o) {
        std::vector<CoalesceGroup> object_groups;
        coalesce_ranges(extents[o], access.waste_ratio, access.max_bytes, access.gap_bytes, object_groups);
        for (CoalesceGroup& g : object_groups) {
            std::map<std::string, std::string> headers{
                {"Range", "bytes=" + std::to_string(g.start) + "-" + std::to_string(g.end - 1)}};
            requests.emplace_back(*urls[o], std::move(headers));
            for (size_t& x : g.extents) x = extents[o][x].slot;   // extent index -> read index
            group_name.push_back(reads[g.extents[0]].name);
            versions.push_back(*reads[g.extents[0]].version);
            groups.push_back(std::move(g));
        }
    }
    Fetched out;
    out.buffers = vortex_http_client().get_many(requests, access.auth, nullptr, nullptr, versions);
    out.at.resize(reads.size());
    for (size_t g = 0; g < groups.size(); ++g) {
        const uint64_t want = static_cast<uint64_t>(groups[g].end - groups[g].start);
        if (out.buffers[g].size() != want)
            fail(*group_name[g] + ": a range read of " + std::to_string(want) + " bytes returned " +
                 std::to_string(out.buffers[g].size()));
        for (const size_t i : groups[g].extents) out.at[i] = {g, reads[i].start - static_cast<uint64_t>(groups[g].start)};
    }
    return out;
}

}  // namespace rugo::vortex

#endif  // RUGO_ENABLE_HTTP
