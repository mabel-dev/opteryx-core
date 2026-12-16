#pragma once
// ChunkEvent — one item of the parquet result writer's output stream
// (docs/NATIVE_RESULT_WRITE_PROPOSAL.md §2.1), carried on a ChunkQueue from the
// engine's ParquetChunkSink (src/cpp/engine/native_parquet_chunk_sink.hpp) to the
// consumer, which forwards each buffer unchanged. One file's events come from the
// one worker that writes it, so they arrive in order (HandoffQueue's per-producer
// FIFO); files of different workers interleave.

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "morsel_queue.hpp"

struct ChunkEvent {
    enum Kind : uint8_t { FILE_START = 0, CHUNK = 1, FILE_END = 2, DONE = 3 };
    Kind kind = CHUNK;
    uint32_t file_id = 0;          // FILE_START / CHUNK / FILE_END
    std::string path;              // FILE_START: where the file goes (the path template's)
    std::vector<uint8_t> bytes;    // CHUNK: the file's next bytes; DONE: manifest.parquet
    int64_t rows = 0;              // FILE_END: the file's rows; DONE: every file's
    int64_t size = 0;              // FILE_END: the file's encoded bytes
    int64_t row_groups = 0;        // FILE_END
    int64_t uncompressed = 0;      // FILE_END: the file's rows' in-memory bytes (its manifest entry's)
    std::vector<uint32_t> files;   // DONE: the file ids in the manifest's order
};

using ChunkQueue = HandoffQueue<std::shared_ptr<ChunkEvent>>;
