// Python bindings of the text-index word splitter: the binder's MATCH, and its tests.
#include "word_splitter.hpp"

#include <nanobind/nanobind.h>

namespace nb = nanobind;

void register_word_splitter(nb::module_& m) {
    m.def(
        "split_words",
        [](nb::bytes text) {
            nb::list out;
            word_splitter::WordSplitter splitter;
            splitter.split({text.c_str(), text.size()},
                           [&](std::string_view term) { out.append(nb::bytes(term.data(), term.size())); });
            return out;
        },
        nb::arg("text"), "The index terms of UTF-8 `text`, in order (src/cpp/word_splitter.hpp).");
    m.def(
        "search_words",
        [](nb::bytes text) {
            nb::list out;
            word_splitter::WordSplitter splitter;
            splitter.search({text.c_str(), text.size()},
                            [&](std::string_view whole, const std::vector<std::string>& terms, bool cut) {
                                nb::list found;
                                for (const std::string& term : terms) found.append(nb::bytes(term.data(), term.size()));
                                out.append(nb::make_tuple(nb::str(whole.data(), whole.size()), found, cut));
                            });
            return out;
        },
        nb::arg("text"), "[(word, the index terms that find it, whether it was cut)] of a UTF-8 query.");
}
