#pragma once
// Which addresses a customer-named host may not resolve to: shared by the HTTP
// client and the PostgreSQL client, which each ask as they connect.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <cstdint>
#include <cstring>
#include <string>

namespace opteryx {

// True for any address that is not a public unicast peer: loopback, RFC 1918,
// CGNAT, link-local (cloud metadata 169.254.169.254), unspecified, multicast,
// reserved, IPv6 ULA/link-local, and IPv4-mapped forms of all of those.
inline bool is_non_public_ipv4(uint32_t a) {
    const uint32_t o1 = a >> 24, o2 = (a >> 16) & 0xFFu;
    return o1 == 0 || o1 == 10 || o1 == 127 || o1 >= 224 ||
           (o1 == 100 && (o2 & 0xC0u) == 64) || (o1 == 169 && o2 == 254) ||
           (o1 == 172 && (o2 & 0xF0u) == 16) || (o1 == 192 && o2 == 168);
}

inline bool is_non_public_address(const struct sockaddr* sa, std::string& text) {
    char buf[INET6_ADDRSTRLEN] = {0};
    if (sa->sa_family == AF_INET) {
        const auto* in4 = reinterpret_cast<const struct sockaddr_in*>(sa);
        ::inet_ntop(AF_INET, &in4->sin_addr, buf, sizeof(buf));
        text = buf;
        return is_non_public_ipv4(ntohl(in4->sin_addr.s_addr));
    }
    if (sa->sa_family == AF_INET6) {
        const auto* in6 = reinterpret_cast<const struct sockaddr_in6*>(sa);
        const uint8_t* b = in6->sin6_addr.s6_addr;
        ::inet_ntop(AF_INET6, &in6->sin6_addr, buf, sizeof(buf));
        text = buf;
        static const uint8_t mapped[12] = {0,0,0,0,0,0,0,0,0,0,0xFF,0xFF};
        if (std::memcmp(b, mapped, 12) == 0)
            return is_non_public_ipv4((uint32_t(b[12]) << 24) | (uint32_t(b[13]) << 16) |
                                      (uint32_t(b[14]) << 8) | uint32_t(b[15]));
        bool zero_prefix = true;
        for (int i = 0; i < 15; ++i) zero_prefix = zero_prefix && b[i] == 0;
        return zero_prefix ||                       // :: and ::1
               (b[0] & 0xFEu) == 0xFC ||            // fc00::/7 unique local
               (b[0] == 0xFE && (b[1] & 0xC0u) == 0x80) ||  // fe80::/10 link-local
               b[0] == 0xFF;                        // ff00::/8 multicast
    }
    text = "family " + std::to_string(sa->sa_family);
    return true;  // not an IP peer at all: never a public HTTP host
}

}  // namespace opteryx
