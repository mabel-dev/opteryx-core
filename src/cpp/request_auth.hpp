#pragma once

#include <string>

// How a remote read authenticates: nothing, one Authorization value for every object (GCS), or AWS
// keys the HTTP client signs each request with as it sends it (docs/S3_SIGNED_REQUEST_READS_DESIGN.md).
// It holds secrets, so it has no text form and must never reach an error, telemetry or a plan's text.
struct RequestAuth {
    enum class Kind { kNone, kBearer, kAwsKeys };
    Kind kind = Kind::kNone;
    std::string bearer;          // kBearer: the whole Authorization value
    std::string region;          // kAwsKeys, from here down
    std::string access_key;
    std::string secret_key;
    std::string session_token;   // empty for a long-lived key
    bool operator==(const RequestAuth&) const = default;
};
