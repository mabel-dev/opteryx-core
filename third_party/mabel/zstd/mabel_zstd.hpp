#pragma once
// A zstd (RFC 8878) decoder holding only what the engine needs. Design, limits and
// measurements: docs/NATIVE_ZSTD_DESIGN.md.
//
// Input is untrusted: any bytes give a Status, never an access outside the buffers given.
// Not supported, and refused: dictionaries, pre-1.0 frames and "magicless" frames.

#include <cstddef>
#include <cstdint>
#include <memory>

namespace mabel::zstd {

enum class Status : uint8_t {
    kOk,
    kCorrupt,
    kTruncated,       // src ends inside a frame
    kOutputTooSmall,  // the frames hold more than dst_size bytes
    kChecksum,        // the content does not match the frame's checksum
    kDictionary,      // the frame needs a dictionary
    kWindowTooLarge,  // StreamReader only: a window over kMaxStreamWindow
};

// A lower-case phrase to follow "zstd: " in a caller's own error. Never null.
const char* status_text(Status status) noexcept;

constexpr size_t kMaxStreamWindow = size_t{128} << 20;

// Entropy tables and the literal buffer. Reused between calls; holds nothing a later call reads.
struct Workspace;
Workspace& thread_workspace();  // this thread's own, freed when the thread exits

// Decodes every frame in src, one after another, into dst. Skippable frames are skipped and an
// empty src gives no output.
//
// dst_size is the most the frames may produce, and nothing is written past it.
//
// *produced is the output size on kOk and 0 otherwise. On any other status the contents of dst
// are unspecified. src and dst must not overlap.
Status decompress(const uint8_t* src, size_t src_size, uint8_t* dst, size_t dst_size,
                  size_t* produced, Workspace& workspace) noexcept;

// The most that decompress(src) can produce, read from frame and block headers alone. Exact when
// every frame declares its size. The caller decides how much of a hostile claim to allocate.
Status output_bound(const uint8_t* src, size_t src_size, size_t* bound) noexcept;

// The first frame in src, which may be a skippable one (content of 0), from its headers alone.
struct FrameInfo {
    size_t stored;          // the bytes of src it takes up
    bool declares_size;
    uint64_t content_size;  // 0 unless declares_size
};
Status frame_info(const uint8_t* src, size_t src_size, FrameInfo* info) noexcept;

// Decodes the same input in pieces, in memory bounded by the frame's window. src must outlive it.
class StreamReader {
public:
    StreamReader(const uint8_t* src, size_t src_size);
    ~StreamReader();
    StreamReader(const StreamReader&) = delete;
    StreamReader& operator=(const StreamReader&) = delete;

    // Fills dst with the next `capacity` bytes. Fewer, with kOk, means the end of the input. An
    // error is final: every later call returns it again. Allocating the window may throw
    // std::bad_alloc.
    Status read(uint8_t* dst, size_t capacity, size_t* produced);

    // Bytes of src taken so far.
    size_t consumed() const noexcept;

private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace mabel::zstd
