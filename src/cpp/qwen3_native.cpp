// The Qwen3-Embedding-0.6B capability (docs/QWEN3_EMBEDDING_DESIGN.md §3).
//
// text -> qwen3::Tokenizer (exact HF ids, <|endoftext|> appended) -> fp32 ONNX forward pass ->
// last-token pooling -> L2 normalise -> fp16. Two C-ABI kernels (D1):
//   draken_embed_qwen3        documents: the text as is
//   draken_embed_query_qwen3  queries: the instruction prepended, no space between
//
// ONNX Runtime is NOT linked: the shared library comes from the `onnxruntime` (CPU) or
// `onnxruntime-gpu` (CUDA) pip package and is dlopened; only the C API headers in
// third_party/onnxruntime are vendored, as for minilm_native.cpp.
#include <nanobind/nanobind.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/vector.h>

#include <dlfcn.h>
#if defined(__linux__)
#include <sched.h>
#endif
#include "onnxruntime_c_api.h"

// Draken vector ABI: the kernels build a DrakenVector result. draken_malloc /
// draken_identity_sel resolve against draken's extension at load time.
#include "core/alloc.h"
#include "core/buffers.h"
#include "core/fp16.h"
#include "core/string_slot.h"
#include "core/vector_alloc.h"
#include "ops/key_id128.h"           // Gryponyx, the query cache key
#include "ops/kernels/kernel_context.h"
#include "ops/kernels/result_helpers.h"   // kernel_preserve_shape
#include "ops/vec_result.h"

#include "qwen3_tokenizer.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <list>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace nb = nanobind;

namespace {

// D4: the width is ruled, not read off whatever model is configured.
constexpr std::size_t kDimensions = 1024;

// ---------------------------------------------------------------------------
// ONNX Runtime, loaded at runtime
// ---------------------------------------------------------------------------

const OrtApi* g_ort = nullptr;

void ort_check(OrtStatus* status, const char* what) {
    if (status == nullptr) return;
    std::string msg = std::string(what) + ": " + g_ort->GetErrorMessage(status);
    g_ort->ReleaseStatus(status);
    throw std::runtime_error(msg);
}

// Once per process; a second path is refused (two runtimes = two allocators and thread pools).
// Never dlclose'd: the kernel pointers handed to the registry live for the process.
void load_onnxruntime(const std::string& library_path) {
    static std::string loaded_path;
    if (g_ort != nullptr) {
        if (library_path != loaded_path)
            throw std::runtime_error("onnxruntime is already loaded from " + loaded_path +
                                     "; refusing to load a second copy from " + library_path);
        return;
    }
    void* handle = dlopen(library_path.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (handle == nullptr)
        throw std::runtime_error("unable to load onnxruntime from " + library_path + ": " +
                                 dlerror());
    using get_api_base_t = const OrtApiBase* (*)();
    auto get_api_base = reinterpret_cast<get_api_base_t>(dlsym(handle, "OrtGetApiBase"));
    if (get_api_base == nullptr)
        throw std::runtime_error(library_path + " does not export OrtGetApiBase");
    const OrtApiBase* base = get_api_base();
    const OrtApi* api = base->GetApi(ORT_API_VERSION);
    if (api == nullptr)
        throw std::runtime_error(std::string("onnxruntime ") + base->GetVersionString() +
                                 " is older than the C API version 30 this engine was built "
                                 "against; install onnxruntime>=1.30");
    g_ort = api;
    loaded_path = library_path;
}

// The cores this process may run on: the fewest of the CPUs online, the affinity mask and a
// cgroup CPU quota (Linux; v2, else v1). Same rule as minilm_native.cpp's cpu_embed_threads,
// which goes with MiniLM (D7); the count comes in as a load argument instead of an env var.
int available_cores() {
    long cores = static_cast<long>(std::thread::hardware_concurrency());
    if (cores <= 0) cores = 1;
#if defined(__linux__)
    cpu_set_t mask;
    CPU_ZERO(&mask);
    if (sched_getaffinity(0, sizeof(mask), &mask) == 0) {
        const long allowed = CPU_COUNT(&mask);
        if (allowed > 0) cores = std::min(cores, allowed);
    }
    auto apply_quota = [&cores](long long quota, long long period) {
        if (quota > 0 && period > 0) {
            const long capped = static_cast<long>((quota + period - 1) / period);
            if (capped > 0) cores = std::min(cores, capped);
        }
    };
    std::ifstream v2("/sys/fs/cgroup/cpu.max");
    if (v2) {
        std::string quota;
        long long period = 0;
        if (v2 >> quota >> period && quota != "max")
            apply_quota(std::strtoll(quota.c_str(), nullptr, 10), period);
    } else {
        std::ifstream q("/sys/fs/cgroup/cpu/cpu.cfs_quota_us");
        std::ifstream p("/sys/fs/cgroup/cpu/cpu.cfs_period_us");
        long long quota = 0, period = 0;
        if (q >> quota && p >> period) apply_quota(quota, period);
    }
#endif
    return static_cast<int>(std::max(cores, 1L));
}

struct EnvDel   { void operator()(OrtEnv* p) const noexcept { if (p) g_ort->ReleaseEnv(p); } };
struct SessDel  { void operator()(OrtSession* p) const noexcept { if (p) g_ort->ReleaseSession(p); } };
struct OptsDel  { void operator()(OrtSessionOptions* p) const noexcept { if (p) g_ort->ReleaseSessionOptions(p); } };
struct CudaDel  { void operator()(OrtCUDAProviderOptionsV2* p) const noexcept { if (p) g_ort->ReleaseCUDAProviderOptions(p); } };
struct MemDel   { void operator()(OrtMemoryInfo* p) const noexcept { if (p) g_ort->ReleaseMemoryInfo(p); } };
struct ValDel   { void operator()(OrtValue* p) const noexcept { if (p) g_ort->ReleaseValue(p); } };
struct ShapeDel { void operator()(OrtTensorTypeAndShapeInfo* p) const noexcept { if (p) g_ort->ReleaseTensorTypeAndShapeInfo(p); } };
struct TypeDel  { void operator()(OrtTypeInfo* p) const noexcept { if (p) g_ort->ReleaseTypeInfo(p); } };
using EnvPtr   = std::unique_ptr<OrtEnv, EnvDel>;
using SessPtr  = std::unique_ptr<OrtSession, SessDel>;
using OptsPtr  = std::unique_ptr<OrtSessionOptions, OptsDel>;
using CudaPtr  = std::unique_ptr<OrtCUDAProviderOptionsV2, CudaDel>;
using MemPtr   = std::unique_ptr<OrtMemoryInfo, MemDel>;
using ValPtr   = std::unique_ptr<OrtValue, ValDel>;
using ShapePtr = std::unique_ptr<OrtTensorTypeAndShapeInfo, ShapeDel>;
using TypePtr  = std::unique_ptr<OrtTypeInfo, TypeDel>;

std::vector<int64_t> tensor_shape(const OrtTensorTypeAndShapeInfo* info) {
    size_t rank = 0;
    ort_check(g_ort->GetDimensionsCount(info, &rank), "GetDimensionsCount");
    std::vector<int64_t> dims(rank);
    ort_check(g_ort->GetDimensions(info, dims.data(), rank), "GetDimensions");
    return dims;
}

// ---------------------------------------------------------------------------
// Qwen3 embedder
// ---------------------------------------------------------------------------

class Qwen3Embedder {
  public:
    //   cpu:  ONNX Runtime's CPU provider, `threads` intra-op threads.
    //   cuda: the CUDA provider (the L4 bulk refresh, D6), TF32 OFF: TF32 rounds fp32 matmul
    //         inputs to a 10-bit mantissa, a silent change of precision (§3.4). A CUDA
    //         provider that cannot start fails the load; there is no CPU fallback.
    enum class Accelerator { cpu, cuda };
    // Rows per forward pass, in token-length order, each batch padded only to its own longest
    // row (§3.1; the gate's batch). Bounds activations whatever one call hands in.
    static constexpr std::size_t kBatch = 16;
    // Search prompts whose rows are kept, least recently used dropped first.
    static constexpr std::size_t kQueryCache = 128;

    Qwen3Embedder(const std::string& model_path, const std::string& tokenizer_path,
                  std::size_t max_tokens, Accelerator accelerator, int threads,
                  std::string instruction)
        : tokenizer_(tokenizer_path), max_tokens_(max_tokens), instruction_(std::move(instruction)) {
        if (max_tokens_ < 2) throw std::runtime_error("max_tokens must be at least 2");
        if (threads < 1) throw std::runtime_error("threads must be at least 1");

        OrtEnv* env = nullptr;
        ort_check(g_ort->CreateEnv(ORT_LOGGING_LEVEL_WARNING, "opteryx_qwen3", &env), "CreateEnv");
        env_.reset(env);

        OrtSessionOptions* opts = nullptr;
        ort_check(g_ort->CreateSessionOptions(&opts), "CreateSessionOptions");
        OptsPtr opts_owner(opts);
        ort_check(g_ort->SetIntraOpNumThreads(opts, threads), "SetIntraOpNumThreads");
        ort_check(g_ort->SetSessionGraphOptimizationLevel(opts, ORT_ENABLE_ALL),
                  "SetSessionGraphOptimizationLevel");
        if (accelerator == Accelerator::cuda) {
            OrtCUDAProviderOptionsV2* cuda_raw = nullptr;
            ort_check(g_ort->CreateCUDAProviderOptions(&cuda_raw), "CreateCUDAProviderOptions");
            CudaPtr cuda(cuda_raw);
            static const char* const keys[2] = {"device_id", "use_tf32"};
            static const char* const values[2] = {"0", "0"};
            ort_check(g_ort->UpdateCUDAProviderOptions(cuda.get(), keys, values, 2),
                      "UpdateCUDAProviderOptions(use_tf32=0)");
            ort_check(g_ort->SessionOptionsAppendExecutionProvider_CUDA_V2(opts, cuda.get()),
                      "SessionOptionsAppendExecutionProvider_CUDA_V2");
        }
        // model.onnx.data is resolved next to model.onnx by ONNX Runtime.
        OrtSession* session = nullptr;
        ort_check(g_ort->CreateSession(env_.get(), model_path.c_str(), opts, &session),
                  "CreateSession");
        session_.reset(session);

        require_io();
        OrtMemoryInfo* mem = nullptr;
        ort_check(g_ort->CreateCpuMemoryInfo(OrtArenaAllocator, OrtMemTypeDefault, &mem),
                  "CreateCpuMemoryInfo");
        memory_info_.reset(mem);
    }

    // Embeds `texts` (as the instruction-prefixed query when `query`) into `out`, row-major,
    // texts.size() x kDimensions fp16. Thread-safe: OrtSession::Run and Tokenizer::encode are.
    // A single query (a search prompt) is answered from the cache when it has been seen:
    // the key is the 128-bit Gryponyx id of the text, the instruction being fixed here.
    void embed(const std::vector<std::string_view>& texts, bool query, uint16_t* out) const {
        if (!query || texts.size() != 1) {
            infer(texts, query, out);
            return;
        }
        static const draken::ops::KeyId128Ctx ids;
        const draken::ops::KeyId128 key = ids.bytes_id(
            reinterpret_cast<const uint8_t*>(texts[0].data()), static_cast<uint32_t>(texts[0].size()));
        {
            std::lock_guard<std::mutex> lock(cache_mutex_);
            for (auto it = cache_.begin(); it != cache_.end(); ++it) {
                if (it->first != key) continue;
                cache_.splice(cache_.begin(), cache_, it);
                std::copy(it->second.begin(), it->second.end(), out);
                ++cache_hits_;
                return;
            }
        }
        // Not under the lock: two first askers of one prompt both infer, and both keep it.
        infer(texts, query, out);
        std::lock_guard<std::mutex> lock(cache_mutex_);
        cache_.emplace_front();
        cache_.front().first = key;
        std::copy(out, out + kDimensions, cache_.front().second.begin());
        if (cache_.size() > kQueryCache) cache_.pop_back();
    }

    std::size_t query_cache_hits() const { return cache_hits_.load(); }

  private:
    void infer(const std::vector<std::string_view>& texts, bool query, uint16_t* out) const {
        if (texts.empty()) return;
        std::vector<std::vector<int32_t>> encoded(texts.size());
        std::string prompt;
        for (std::size_t i = 0; i < texts.size(); ++i) {
            if (query) {
                prompt.assign(instruction_);
                prompt.append(texts[i]);
                encoded[i] = tokenizer_.encode(prompt, max_tokens_);
            } else {
                encoded[i] = tokenizer_.encode(texts[i], max_tokens_);
            }
        }
        std::vector<std::size_t> order(texts.size());
        for (std::size_t i = 0; i < order.size(); ++i) order[i] = i;
        std::stable_sort(order.begin(), order.end(), [&](std::size_t a, std::size_t b) {
            return encoded[a].size() < encoded[b].size();
        });
        for (std::size_t at = 0; at < order.size(); at += kBatch) {
            const std::size_t end = std::min(at + kBatch, order.size());
            forward(encoded, &order[at], end - at, encoded[order[end - 1]].size(), out);
        }
    }

    // One pass over `count` rows (indices into `encoded`), right-padded to `width`. Causal
    // attention: a real position never sees the padding after it, so each row's last real
    // position (its <|endoftext|>) is its embedding (§3.1).
    void forward(const std::vector<std::vector<int32_t>>& encoded, const std::size_t* rows,
                 std::size_t count, std::size_t width, uint16_t* out) const {
        std::vector<int64_t> input_ids(count * width, tokenizer_.eos_id());
        std::vector<int64_t> attention_mask(count * width, 0);
        for (std::size_t r = 0; r < count; ++r) {
            const std::vector<int32_t>& ids = encoded[rows[r]];
            for (std::size_t c = 0; c < ids.size(); ++c) {
                input_ids[r * width + c] = ids[c];
                attention_mask[r * width + c] = 1;
            }
        }
        const int64_t shape[2] = {static_cast<int64_t>(count), static_cast<int64_t>(width)};
        std::vector<int64_t>* buffers[2] = {&input_ids, &attention_mask};
        ValPtr owned[2];
        const OrtValue* inputs[2] = {nullptr, nullptr};
        for (std::size_t i = 0; i < 2; ++i) {
            OrtValue* v = nullptr;
            ort_check(g_ort->CreateTensorWithDataAsOrtValue(
                          memory_info_.get(), buffers[i]->data(), buffers[i]->size() * sizeof(int64_t),
                          shape, 2, ONNX_TENSOR_ELEMENT_DATA_TYPE_INT64, &v),
                      "CreateTensorWithDataAsOrtValue");
            owned[i].reset(v);
            inputs[i] = v;
        }
        static const char* const input_names[2] = {"input_ids", "attention_mask"};
        static const char* const output_names[1] = {"last_hidden_state"};
        OrtValue* out_raw = nullptr;
        ort_check(g_ort->Run(session_.get(), nullptr, input_names, inputs, 2, output_names, 1, &out_raw),
                  "Run");
        ValPtr output(out_raw);

        OrtTensorTypeAndShapeInfo* info_raw = nullptr;
        ort_check(g_ort->GetTensorTypeAndShape(output.get(), &info_raw), "GetTensorTypeAndShape");
        ShapePtr info(info_raw);
        const std::vector<int64_t> s = tensor_shape(info.get());
        if (s.size() != 3 || static_cast<std::size_t>(s[0]) != count ||
            static_cast<std::size_t>(s[1]) != width || static_cast<std::size_t>(s[2]) != kDimensions)
            throw std::runtime_error("qwen3 output tensor shape does not match its input");
        const float* hidden = nullptr;
        ort_check(g_ort->GetTensorMutableData(output.get(), (void**)&hidden), "GetTensorMutableData");

        for (std::size_t r = 0; r < count; ++r) {
            const float* v = hidden + (r * width + encoded[rows[r]].size() - 1) * kDimensions;
            double norm = 0.0;
            for (std::size_t d = 0; d < kDimensions; ++d) norm += static_cast<double>(v[d]) * v[d];
            if (!(norm > 0.0) || !std::isfinite(norm))
                throw std::runtime_error("qwen3 produced a zero or non-finite embedding");
            const float inv = static_cast<float>(1.0 / std::sqrt(norm));
            uint16_t* dst = out + rows[r] * kDimensions;
            for (std::size_t d = 0; d < kDimensions; ++d)
                dst[d] = fp16_ieee_from_fp32_value(v[d] * inv);
        }
    }

    // Inputs exactly {input_ids, attention_mask}; output 0 is last_hidden_state, fp32,
    // [batch, sequence, 1024] (dev/qwen3_embedding_export.py). Anything else is refused.
    void require_io() const {
        OrtAllocator* allocator = nullptr;
        ort_check(g_ort->GetAllocatorWithDefaultOptions(&allocator), "GetAllocatorWithDefaultOptions");
        auto name_of = [&](bool input, std::size_t i) {
            char* name = nullptr;
            ort_check(input ? g_ort->SessionGetInputName(session_.get(), i, allocator, &name)
                            : g_ort->SessionGetOutputName(session_.get(), i, allocator, &name),
                      "SessionGet{Input,Output}Name");
            std::string s(name);
            ort_check(g_ort->AllocatorFree(allocator, name), "AllocatorFree");
            return s;
        };
        std::size_t n_in = 0, n_out = 0;
        ort_check(g_ort->SessionGetInputCount(session_.get(), &n_in), "SessionGetInputCount");
        ort_check(g_ort->SessionGetOutputCount(session_.get(), &n_out), "SessionGetOutputCount");
        if (n_in != 2 || n_out != 1)
            throw std::runtime_error("qwen3 model must take 2 inputs and give 1 output");
        const std::string a = name_of(true, 0), b = name_of(true, 1);
        if (!((a == "input_ids" && b == "attention_mask") || (a == "attention_mask" && b == "input_ids")))
            throw std::runtime_error("qwen3 model inputs must be input_ids and attention_mask");
        if (name_of(false, 0) != "last_hidden_state")
            throw std::runtime_error("qwen3 model output must be last_hidden_state");
        OrtTypeInfo* type_raw = nullptr;
        ort_check(g_ort->SessionGetOutputTypeInfo(session_.get(), 0, &type_raw), "SessionGetOutputTypeInfo");
        TypePtr type_info(type_raw);
        const OrtTensorTypeAndShapeInfo* tensor_info = nullptr;
        ort_check(g_ort->CastTypeInfoToTensorInfo(type_info.get(), &tensor_info), "CastTypeInfoToTensorInfo");
        if (tensor_info == nullptr) throw std::runtime_error("qwen3 output is not a tensor");
        ONNXTensorElementDataType element;
        ort_check(g_ort->GetTensorElementType(tensor_info, &element), "GetTensorElementType");
        const std::vector<int64_t> dims = tensor_shape(tensor_info);
        if (element != ONNX_TENSOR_ELEMENT_DATA_TYPE_FLOAT || dims.size() != 3 ||
            dims[2] != static_cast<int64_t>(kDimensions))
            throw std::runtime_error("qwen3 output must be fp32 [batch, sequence, 1024]");
    }

    qwen3::Tokenizer tokenizer_;
    std::size_t max_tokens_;
    std::string instruction_;
    EnvPtr env_;
    SessPtr session_;
    MemPtr memory_info_;
    mutable std::mutex cache_mutex_;
    mutable std::list<std::pair<draken::ops::KeyId128, std::array<uint16_t, kDimensions>>> cache_;
    mutable std::atomic<std::size_t> cache_hits_{0};
};

// Process-lifetime and deliberately never destroyed: the kernel pointers are process-lifetime,
// and destroying a session at exit runs after onnxruntime's own statics are torn down.
Qwen3Embedder* g_embedder = nullptr;
std::string g_model;

// A static literal, not draken_error_sentinel: that writes a thread_local owned by another
// extension's copy of error_handling.cpp (see minilm_native.cpp).
inline VecResult kernel_error(const char* msg) {
    VecResult r{};
    r.data = nullptr;
    r.error_msg = msg;
    return r;
}

// Embed the K physical values and keep the operand's encoding: row i reads
// data[selection[i]]. A constant operand embeds once and stays one row rather than being
// copied out to n identical 2 KB rows (draken_embed does the same). Null in, null out (via
// the copied validity). No Python on this path: it runs without the GIL.
VecResult embed_kernel(void* ctx, const DrakenVector* const* args, uint32_t nargs, bool query) {
    if (nargs != 1u) return kernel_error("draken_embed: expected 1 argument");
    if (g_embedder == nullptr) return kernel_error("draken_embed: qwen3 capability is not loaded");
    const DrakenVector* v = args[0];
    if (v->type != DRAKEN_VARCHAR && v->type != DRAKEN_NVARCHAR && v->type != DRAKEN_VARBINARY)
        return kernel_error("draken_embed: string operand required");
    if (ctx == nullptr) return kernel_error("draken_embed: missing vector dimension context");
    if (static_cast<const struct vector_dim_ctx*>(ctx)->dimension != kDimensions)
        return kernel_error("draken_embed: caller asked for a width the qwen3 capability cannot produce");

    const uint32_t k = v->data_length;
    const auto* sa = static_cast<const DrakenStringArena*>(v->data);
    const std::size_t row_bytes = kDimensions * sizeof(uint16_t);
    uint16_t* phys = nullptr;
    VecResult r{};
    try {
        std::vector<std::string_view> texts;
        texts.reserve(k);
        for (uint32_t j = 0; j < k; ++j) {
            const DrakenStringSlot* slot = &sa->slots[j];
            texts.emplace_back(reinterpret_cast<const char*>(str_data(slot, sa->arena)), str_length(slot));
        }
        phys = static_cast<uint16_t*>(draken_malloc((k > 0u ? k : 1u) * row_bytes));
        if (!phys) throw std::bad_alloc();
        g_embedder->embed(texts, query, phys);
        r.data = phys;
        r.type = DRAKEN_VECTOR_FP16;
        kernel_preserve_shape(r, v);
    } catch (const std::bad_alloc&) {
        draken_free(phys); draken_free(r.validity);
        return kernel_error("draken_embed: allocation failed");
    } catch (const std::exception&) {
        draken_free(phys); draken_free(r.validity);
        return kernel_error("draken_embed: qwen3 inference failed");
    }
    r.vec_dimension = static_cast<uint16_t>(kDimensions);
    return r;
}

}  // namespace

extern "C" VecResult draken_embed_qwen3(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    return embed_kernel(ctx, args, nargs, /*query=*/false);
}

extern "C" VecResult draken_embed_query_qwen3(void* ctx, const DrakenVector* const* args,
                                              uint32_t nargs) {
    return embed_kernel(ctx, args, nargs, /*query=*/true);
}

NB_MODULE(qwen3_native, m) {
    // Load onnxruntime, build the process-lifetime embedder, and hand back
    // (document_kernel_ptr, query_kernel_ptr, dimensions) for
    // opteryx.types.vectors.embedding_capability.load_qwen3_capability, which registers
    // them: what EMBED means is decided in Python at registration, not by an import side effect.
    m.def(
        "load_embed_capability",
        [](const std::string& library_path, const std::string& model_path,
           const std::string& tokenizer_path, std::size_t max_tokens, const std::string& accelerator,
           int threads, const std::string& instruction) {
            Qwen3Embedder::Accelerator mode;
            if (accelerator == "cpu") mode = Qwen3Embedder::Accelerator::cpu;
            else if (accelerator == "cuda") mode = Qwen3Embedder::Accelerator::cuda;
            else throw std::runtime_error("unknown qwen3 accelerator '" + accelerator + "' (cpu or cuda)");
            load_onnxruntime(library_path);
            if (g_embedder == nullptr) {
                g_embedder = new Qwen3Embedder(model_path, tokenizer_path, max_tokens, mode,
                                               threads > 0 ? threads : available_cores(), instruction);
                g_model = model_path;
            } else {
                // The kernels are process-lifetime; a second configuration would be ignored.
                throw std::runtime_error("the qwen3 embedding capability is already loaded from " +
                                         g_model + "; one per process");
            }
            return nb::make_tuple(reinterpret_cast<std::uintptr_t>(&draken_embed_qwen3),
                                  reinterpret_cast<std::uintptr_t>(&draken_embed_query_qwen3),
                                  kDimensions);
        },
        nb::arg("library_path"), nb::arg("model_path"), nb::arg("tokenizer_path"),
        nb::arg("max_tokens"), nb::arg("accelerator"), nb::arg("threads"), nb::arg("instruction"));

    // Dev / test surface: the loaded capability's fp16 rows for `texts` as raw bytes,
    // row-major, len(texts) * 1024 * 2 — exactly what the kernels produce. GIL released.
    m.def(
        "embed_to_fp16_bytes",
        [](const std::vector<std::string>& texts, bool query) {
            if (g_embedder == nullptr) throw std::runtime_error("the qwen3 capability is not loaded");
            std::vector<uint16_t> out(texts.size() * kDimensions);
            {
                nb::gil_scoped_release release;
                const std::vector<std::string_view> views(texts.begin(), texts.end());
                g_embedder->embed(views, query, out.data());
            }
            return nb::bytes(reinterpret_cast<const char*>(out.data()), out.size() * sizeof(uint16_t));
        },
        nb::arg("texts"), nb::arg("query"));

    // Dev / test surface: queries answered from the cache since load.
    m.def("query_cache_hits", []() {
        if (g_embedder == nullptr) throw std::runtime_error("the qwen3 capability is not loaded");
        return g_embedder->query_cache_hits();
    });

    // Dev / test surface: the token-equality gate (tests/embeddings) compares these ids with the
    // reference tokenizer's.
    nb::class_<qwen3::Tokenizer>(m, "Tokenizer")
        .def(nb::init<const std::string&>(), nb::arg("tokenizer_json_path"))
        .def(
            "encode",
            [](const qwen3::Tokenizer& self, const std::vector<std::string>& texts, std::size_t max_tokens) {
                std::vector<std::vector<int32_t>> out(texts.size());
                {
                    nb::gil_scoped_release release;
                    for (std::size_t i = 0; i < texts.size(); ++i) out[i] = self.encode(texts[i], max_tokens);
                }
                return out;
            },
            nb::arg("texts"), nb::arg("max_tokens"))
        .def_prop_ro("eos_id", &qwen3::Tokenizer::eos_id);
}
