#pragma once

#include <string>
#include <vector>

namespace opteryx {

// Ask the kernel to read every compiled module (.so), library and unoptimised .pyc under
// `roots` into the page cache. Returns at once: the work is done by detached threads.
// Linux only; does nothing on other platforms, which have no posix_fadvise.
void start_read_ahead(std::vector<std::string> roots);

}  // namespace opteryx
