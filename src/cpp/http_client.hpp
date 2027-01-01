/**
 * Pure C++ HTTP client for Opteryx IO stack.
 *
 * Intentionally has zero knowledge of Python. Types are std::, errors are
 * std::runtime_error. The Cython layer owns all Python type translation.
 *
 * Thread-safety model:
 * - get() / head(): use curl_easy_perform() — thread-safe, each call owns its
 *   own CURL* easy handle. A CURLSH* share handle (with per-data-type mutex array)
 *   provides shared connection/DNS cache across threads. Per-data-type mutexes are
 *   required because libcurl may lock DNS and CONNECT independently in one operation;
 *   a single mutex would deadlock on the second acquire from the same thread.
 * - get_many() / head_many(): drive the calling thread's persistent CURLM*,
 *   running all N transfers on that thread without CURLOPT_SHARE. The CURLM's
 *   connection cache persists across calls on the thread, so consecutive
 *   batches reuse warm connections; CURLSH is not used to avoid any
 *   cross-thread mutex contention.
 */

#pragma once

#include <cstdint>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "request_auth.hpp"

#include <curl/curl.h>  // needed for curl_lock_data / curl_lock_access in callback signatures

// Thrown on an HTTP/transport failure. `retryable` is true for transient causes
// (connection/timeout/recv errors and 5xx/429); a non-retryable HttpError (4xx)
// is a hard failure. Subclass of std::runtime_error so existing Cython `except +`
// translation and callers that catch std::runtime_error are unaffected.
struct HttpError : std::runtime_error {
    bool retryable;
    long http_status;   // 0 if the failure was a CURL-level error
    HttpError(const std::string& what, bool retryable_, long status)
        : std::runtime_error(what), retryable(retryable_), http_status(status) {}
};

// The HttpError::http_status of a response that came from another version of the object than
// the read was given (object_version): what a store answers a failed precondition with.
constexpr long kObjectChanged = 412;
inline constexpr char kObjectChangedText[] =
    "the file changed while the query was reading it, so the query was stopped. Run it again: ";

// The part of a scan's error that says a file changed, or "". A scan reports its failure as
// text, its class and status gone, and only this cause is the reader's to act on.
inline std::string object_changed_message(const std::string& error) {
    const size_t at = error.find(kObjectChangedText);
    return at == std::string::npos ? std::string() : error.substr(at);
}

// The version of the object a response states, from its headers (lower-case keys); "" when it
// states none. A HEAD and every ranged GET of one unchanged object give the same answer.
// opteryx/connectors/io_systems/_file_info.py version_from_headers says what each form means.
std::string object_version(const std::map<std::string, std::string>& headers);

// Per-call tuning for get()/get_many(). A null tuning pointer at the call site
// means "use HttpClient::default_tuning()" (the process-wide env-derived
// values, resolved once). A non-null pointer is a query-scoped override —
// e.g. Opteryx's SET-able http_* variables, resolved fresh per query in
// Python/Cython and passed down by value, NEVER stored on the (thread_local,
// process-lifetime) HttpClient itself. Passing by value here is what makes a
// per-query SET override safe despite HttpClient's thread_local lifetime: no
// mutable client state is touched, so one query's override can never leak
// into the next query serviced by the same worker thread.
struct HttpTuning {
    long   max_host_connections      = 3;               // get_many()'s per-host connection cap
    int    max_retries                = 2;               // transient-failure retry budget

    // ── Deadlines (docs/REMOTE_READ_FLOW_CONTROL_DESIGN.md §4.1) ──────────
    // A transfer fails when no byte arrives for stall_ms, when connecting takes
    // connect_ms, or at ceiling_ms however it is progressing. None depends on the
    // request's size or an assumed bandwidth: a busy link is never a timeout.
    long   stall_ms                   = 5000;
    long   ceiling_ms                 = 30000;
    long   connect_ms                 = 2000;

    // ── HTTP/2 multiplexing ────────────────────────────────────────────────
    // get_many() adds every range's easy handle to one CURLM at once. WITHOUT
    // CURLOPT_PIPEWAIT, libcurl opens a SEPARATE connection per handle rather
    // than waiting to learn the first connection can multiplex — so an N-column
    // row-group fetch dials up to min(max_host_connections, N) TCP+TLS
    // connections against a server (GCS) that speaks HTTP/2 and would carry all
    // N on one. PIPEWAIT is adaptive: if the server turns out NOT to negotiate
    // h2, libcurl falls back to opening additional connections, so this is safe
    // against HTTP/1.1 endpoints (MinIO / S3-compatible / dev/throttle_server.py)
    // in a way that simply forcing max_host_connections=1 is NOT — that would
    // serialise catastrophically there.
    //
    // EVIDENCE, and what it does NOT show. Measured on production GCS
    // (2026-07-24, clickbench hits, 396 row groups, workers=16) by PROXY —
    // forcing a single connection via max_host_connections=1, NOT by testing
    // PIPEWAIT itself:
    //   1 column  → no effect (nothing to multiplex)
    //   8 columns → 9.0% faster than the cap=3 default
    //   20 columns→ 11.5% faster; throughput FLAT across range counts (63.5 →
    //               63.1 MB/s) where cap=16 DEGRADED (53.8 → 52.1 MB/s)
    // i.e. the cost tracked REQUEST COUNT, not bytes. Ordering confound was
    // controlled (ascending and reversed both reproduced within 0.25s).
    //
    // CAVEATS, both found AFTER the above:
    //  1. REGIME-DEPENDENT. Re-measured ~1.5h later with the link topping out
    //     near 51 MB/s instead of 63, the cap effect VANISHED entirely
    //     (cap=1 30.28s vs cap=16 30.06s). Connection count appears to matter
    //     only while there is bandwidth headroom.
    //  2. PIPEWAIT IS NOT A FREE WAY TO GET THAT WIN. Capping connections costs
    //     nothing extra; PIPEWAIT can cost a serialised handshake (see
    //     use_pipewait below). The proxy measurement says nothing about whether
    //     PIPEWAIT nets out positive — that is still unmeasured.
    // NOTE these are two INDEPENDENT settings and conflating them (as an earlier
    // revision did) leaves the pre-existing behaviour unreachable, so there is no
    // control to measure against:
    //   use_multiplexing = CURLMOPT_PIPELINING. libcurl >= 7.62 already defaults
    //     this to CURLPIPE_MULTIPLEX, so `true` here == the historical default.
    //   use_pipewait     = CURLOPT_PIPEWAIT. NOT the historical default, and not
    //     free: on a batch that finds no warm connection in the thread's CURLM
    //     (the thread's first batch, or after the server closed idle ones),
    //     PIPEWAIT serialises [TCP + TLS + h2 negotiate] ahead of the batch's
    //     transfers, where without it the handshakes overlap. (The measurements
    //     above predate the per-thread CURLM, when EVERY batch dialled fresh.)
    //     Whether the multiplexing win exceeds that latency is exactly what has
    //     to be measured — hence default false, opt-in.
    bool   use_multiplexing           = true;             // CURLMOPT_PIPELINING
    bool   use_pipewait               = false;            // CURLOPT_PIPEWAIT
    // Diagnostic escape hatch: pin to HTTP/1.1. Only reason to set this is to
    // MEASURE h2's contribution (with multiplexing unavailable, a low
    // max_host_connections should become catastrophic rather than faster).
    // Not a performance knob — leaving it true costs the multiplexing above.
    bool   force_http11               = false;            // CURLOPT_HTTP_VERSION
};

// What one caller's transfer attempts met, summed by the caller so a scan reports
// its own retries and which deadline fired, not the process's.
struct HttpCallStats {
    uint64_t retries          = 0;  // attempts re-issued after a transient failure
    uint64_t stalls           = 0;  // attempts failed by HttpTuning::stall_ms
    uint64_t ceiling_timeouts = 0;  // attempts failed by HttpTuning::ceiling_ms
};

class HttpClient {
public:
    /**
     * Create HTTP client with shared connection/DNS cache.
     *
     * Detects CA bundle path at construction time to avoid SSL cert errors
     * when running from a manylinux wheel where libcurl has a compiled-in
     * path that may not exist on the deployment system.
     *
     * @throws std::runtime_error if CURLSH init fails
     */
    // deny_private_addresses: refuse any connection whose peer is not a public
    // unicast address (checked per socket, so redirects are covered).
    HttpClient(int max_connections = 128, bool deny_private_addresses = false);
    ~HttpClient();

    // Non-copyable — share handle is not copyable
    HttpClient(const HttpClient&) = delete;
    HttpClient& operator=(const HttpClient&) = delete;

    /**
     * Perform HTTP GET request (thread-safe).
     *
     * Uses curl_easy_perform() — each call has its own CURL* easy handle.
     * Sets CURLOPT_SHARE so the shared connection/DNS cache is used. Retries
     * transient failures (per `tuning.max_retries`) under the progress deadlines
     * `tuning.stall_ms` / `ceiling_ms` / `connect_ms`, as get_many() does.
     *
     * @param url      URL to fetch
     * @param headers  Optional request headers (e.g. Range)
     * @param auth     The credential; a request signed with AWS keys never follows a redirect
     * @param tuning   Optional per-call override; nullptr uses default_tuning()
     * @param version  The object_version() the response must state ("" = any), or
     *                 "s:<size>" for an object whose store states none; a response from another
     *                 version throws HttpError with status kObjectChanged
     * @return Response body bytes
     * @throws HttpError on network error, timeout, or HTTP 4xx/5xx
     */
    std::vector<uint8_t> get(
        const std::string& url,
        const std::map<std::string, std::string>& headers = {},
        const RequestAuth& auth = {},
        const HttpTuning* tuning = nullptr,
        HttpCallStats* stats = nullptr,
        const std::string& version = {}
    );

    /**
     * Perform HTTP HEAD request (thread-safe).
     *
     * Uses curl_easy_perform() — each call has its own CURL* easy handle.
     *
     * @param url     URL to query
     * @param headers Optional request headers
     * @param auth    The credential, as get()
     * @return Response headers map (lower-case keys)
     * @throws std::runtime_error on network error, timeout, or HTTP 4xx/5xx
     */
    std::map<std::string, std::string> head(
        const std::string& url,
        const std::map<std::string, std::string>& headers = {},
        const RequestAuth& auth = {}
    );

    /**
     * Perform one HTTP PUT of `size` bytes from `data` (thread-safe; own easy handle).
     *
     * Unlike get()/head(), a non-2xx status is NOT an error here: a GCS resumable
     * upload answers every in-progress chunk with 308, and only the caller can say
     * which statuses mean what. Throws HttpError only when no response arrived
     * (transport failure), marked retryable when curl says so.
     *
     * @return the status, the response headers (lower-case keys) and the body
     */
    struct PutResponse {
        long                               status = 0;
        std::map<std::string, std::string> headers;
        std::vector<uint8_t>               body;
    };
    PutResponse put(
        const std::string& url,
        const uint8_t* data,
        size_t size,
        const std::map<std::string, std::string>& headers,
        long timeout_ms
    );

    /**
     * Perform multiple HTTP GET requests concurrently (single-threaded CURLM).
     *
     * Drives the calling thread's persistent CURLM* event loop — never shared
     * across threads, and its connection cache survives across calls, so
     * consecutive batches reuse warm connections. All N transfers run
     * concurrently on the calling thread.
     * This is what CURLM is designed for: one thread, N concurrent transfers.
     *
     * GIL should be released by the Cython caller for the entire duration
     * so Python threads are not blocked while network I/O runs.
     *
     * @param requests  Vector of (url, headers) pairs
     * @param auth      The one credential every request carries, as get()
     * @param tuning    Optional per-call override; nullptr uses default_tuning()
     * @param versions  Parallel to requests, each as get()'s `version`; empty = any
     * @return Vector of response bodies in the same order as requests
     * @throws HttpError on any network error, timeout, or HTTP 4xx/5xx
     */
    std::vector<std::vector<uint8_t>> get_many(
        const std::vector<std::pair<std::string, std::map<std::string, std::string>>>& requests,
        const RequestAuth& auth = {},
        const HttpTuning* tuning = nullptr,
        HttpCallStats* stats = nullptr,
        const std::vector<std::string>& versions = {}
    );

    /**
     * Perform multiple HTTP HEAD requests concurrently (single-threaded CURLM).
     *
     * Mirrors get_many(): the calling thread's persistent CURLM*, all N
     * HEAD requests run concurrently on the calling thread. This is the batch
     * counterpart to head() — callers resolving metadata for many objects
     * (e.g. a manifest fan-out) must use this instead of dispatching per-path
     * head() calls onto a Python-level thread pool: that pattern requires each
     * worker thread to cross back into the interpreter (GIL acquire, Python
     * object construction) once per path, which is exactly the native/Python
     * boundary this engine forbids on anything but the planning hand-off.
     * head_many() keeps the whole batch on the native side; the GIL is
     * released once for the entire call, not once per request.
     *
     * @param requests  Vector of (url, headers) pairs
     * @param auth      The one credential every request carries, as get()
     * @param tuning    Optional per-call override; nullptr uses default_tuning()
     * @return Vector of response-header maps (lower-case keys), same order as requests
     * @throws HttpError on any network error, timeout, or HTTP 4xx/5xx
     */
    std::vector<std::map<std::string, std::string>> head_many(
        const std::vector<std::pair<std::string, std::map<std::string, std::string>>>& requests,
        const RequestAuth& auth = {},
        const HttpTuning* tuning = nullptr
    );

    // Process-wide defaults, each resolved from its OPTERYX_HTTP_* env var
    // exactly once (Meyer's singleton) and cached for the life of the process.
    // This is what get()/get_many() fall back to when called with tuning=nullptr.
    static HttpTuning default_tuning();


    /**
     * Probe common CA bundle locations and return the first readable one.
     * Returns empty string if none found (curl uses its built-in default).
     * Public so the DirectPath reader verifies against the same bundle.
     */
    static std::string find_ca_bundle();

private:
    void*       share_handle_;                   // CURLSH* — shared connection/DNS cache
    std::mutex  share_mutexes_[CURL_LOCK_DATA_LAST]; // one mutex per curl_lock_data type
    int         max_connections_;                // per-host connection cap used by get_many()
    bool        deny_private_;                   // refuse non-public peers (see ctor)
    std::string user_agent_;
    std::string ca_bundle_;                      // Path to CA bundle found at init time

    /**
     * Apply CA bundle and SSL verification settings to a CURL easy handle.
     */
    void configure_ssl(void* easy_handle) const;

    /**
     * Apply the CURLSH share handle to a CURL easy handle.
     * Only used by get() / head() — NOT by get_many() which uses its own CURLM.
     */
    void configure_share(void* easy_handle) const;

    // CURLSH mutex callbacks — called by libcurl when it needs to serialize
    // access to shared data. Each curl_lock_data type uses its own mutex slot
    // so libcurl can independently lock DNS while holding a CONNECT lock.
    static void _share_lock(CURL*, curl_lock_data data, curl_lock_access, void* userp);
    static void _share_unlock(CURL*, curl_lock_data data, void* userp);
};

// get_many()'s retry backoff, for another transport that moves the same GCS bytes
// (DirectPath gRPC, src/cpp/gcs_grpc/directpath_fetch.cpp), so both retry alike.
namespace http_link {

unsigned backoff_ms(int attempt);

}  // namespace http_link
