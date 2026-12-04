#pragma once

// Signed __int128 overflow-checked multiply. Never use __builtin_mul_overflow on
// signed __int128: clang < 19 lowers it to compiler-rt's __muloti4, which libgcc
// (clang's default runtime on Linux) does not provide, so the .so fails to load.
// Unsigned __int128 overflow lowers inline everywhere, so work on magnitudes.
// Returns true on overflow; *out then holds the wrapped product, as the builtin.
inline bool i128_mul_overflow(__int128 a, __int128 b, __int128* out) noexcept {
    using u128 = unsigned __int128;
    const bool neg = (a < 0) != (b < 0);
    const u128 ua = a < 0 ? u128(0) - static_cast<u128>(a) : static_cast<u128>(a);
    const u128 ub = b < 0 ? u128(0) - static_cast<u128>(b) : static_cast<u128>(b);
    u128 mag;
    const bool wrapped = __builtin_mul_overflow(ua, ub, &mag);
    *out = static_cast<__int128>(neg ? u128(0) - mag : mag);
    return wrapped || mag > (u128(1) << 127) - (neg ? 0 : 1);
}
