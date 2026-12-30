#include "read_ahead.h"

#ifdef __linux__
#include <condition_variable>
#include <fcntl.h>
#include <filesystem>
#include <memory>
#include <mutex>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#endif

namespace opteryx {

#ifdef __linux__
namespace {

constexpr int kThreads = 4;          // a hint blocks while the disk queue is full
constexpr off_t kChunk = 128 * 1024; // the kernel reads no more than about this much for one hint

void hint(const std::string& path) {
    // Only a hint: a file that cannot be opened is reported by the import that needs it.
    const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return;
    struct stat st;
    if (fstat(fd, &st) == 0)
        for (off_t at = 0; at < st.st_size; at += kChunk) posix_fadvise(fd, at, kChunk, POSIX_FADV_WILLNEED);
    close(fd);
}

// The threads share out folders, not files, and hint each folder's files before the rest of the
// tree is listed: with nothing cached, listing every folder first delayed the first hint ~35 ms.
struct ReadAhead {
    std::vector<std::string> folders;
    int listing = 0;  // threads that may still add folders
    std::mutex mutex;
    std::condition_variable changed;

    void run() {
        namespace fs = std::filesystem;
        std::unique_lock lock(mutex);
        while (true) {
            changed.wait(lock, [this] { return !folders.empty() || listing == 0; });
            if (folders.empty()) return;
            const std::string folder = std::move(folders.back());
            folders.pop_back();
            ++listing;
            lock.unlock();

            std::vector<std::string> inner, files;
            std::error_code ec;  // a folder this install does not have lists as empty
            for (fs::directory_iterator it(folder, ec), end; !ec && it != end; it.increment(ec)) {
                const std::string name = it->path().filename().string();
                std::error_code unreadable;
                if (it->is_directory(unreadable))
                    inner.push_back(it->path().string());
                else if (name.find(".so") != std::string::npos ||
                         (name.ends_with(".pyc") && name.find(".opt-") == std::string::npos))
                    files.push_back(it->path().string());
            }

            lock.lock();
            folders.insert(folders.end(), inner.begin(), inner.end());
            --listing;
            changed.notify_all();
            lock.unlock();
            for (const std::string& file : files) hint(file);
            lock.lock();
        }
    }
};

}  // namespace

void start_read_ahead(std::vector<std::string> roots) {
    auto work = std::make_shared<ReadAhead>();
    work->folders = std::move(roots);
    for (int t = 0; t < kThreads; ++t) std::thread([work] { work->run(); }).detach();
}
#else
void start_read_ahead(std::vector<std::string>) {}
#endif

}  // namespace opteryx
