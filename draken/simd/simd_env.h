#pragma once

#ifdef __cplusplus
extern "C" {
#endif

// Check environment-driven policies and abort if configured and requirements
// are not met.
void opteryx_check_simd_env_or_abort();

// Simple wrappers to expose CPU probe results to external modules.
int opteryx_cpu_supports_avx2();
int opteryx_cpu_supports_neon();

// The ISA extensions of the machine we are running on (not the build target).
// Writes up to `cap` static, NUL-terminated names to `out`; returns the total
// count, which exceeds `cap` when `out` was too small.
int opteryx_cpu_features(const char** out, int cap);

#ifdef __cplusplus
}
#endif
