// net.h -- shared UDP helpers and the garbler (proposal Section 8)
#pragma once
#include "blast/protocol.h"
#include <array>
#include <chrono>
#include <cstdio>
#include <random>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace blast {

using Clock = std::chrono::steady_clock;   // monotonic clock for all timers

// Drops whole datagrams before sendto with probability p.
// Each endpoint uses its own recorded seed so runs are repeatable.
struct Garbler {
    std::mt19937 rng;
    std::bernoulli_distribution drop;
    std::array<uint64_t, MSG_TYPES + 1> attempts{};   // indexed by message type 1..MSG_TYPES
    std::array<uint64_t, MSG_TYPES + 1> drops{};
    Garbler(double p, uint32_t seed) : rng(seed), drop(p) {}
};

// Returns false only on a real local socket error.
// A simulated drop looks like a successful send to the protocol.
inline bool send_with_loss(int sock, const sockaddr_in& to,
                           const std::vector<uint8_t>& msg, Garbler& g) {
    int t = msg.empty() ? 0 : msg[0];
    if (t >= 1 && t <= MSG_TYPES) g.attempts[t]++;
    if (g.drop(g.rng)) {
        if (t >= 1 && t <= MSG_TYPES) g.drops[t]++;
        return true;
    }
    ssize_t n = sendto(sock, msg.data(), msg.size(), 0,
                       reinterpret_cast<const sockaddr*>(&to), sizeof(to));
    return n == ssize_t(msg.size());
}

inline int ms_left(Clock::time_point deadline) {
    auto d = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()).count();
    return d < 0 ? 0 : int(d);
}

inline bool same_peer(const sockaddr_in& a, const sockaddr_in& b) {
    return a.sin_addr.s_addr == b.sin_addr.s_addr && a.sin_port == b.sin_port;
}

inline bool resolve(const char* host, uint16_t port, sockaddr_in& out) {
    addrinfo hints{}, *res = nullptr;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_DGRAM;
    if (getaddrinfo(host, nullptr, &hints, &res) != 0 || !res) return false;
    out = *reinterpret_cast<sockaddr_in*>(res->ai_addr);
    out.sin_port = htons(port);
    freeaddrinfo(res);
    return true;
}

// Request 1 MiB kernel buffers and report what the OS actually granted.
inline void set_socket_buffers(int sock, bool verbose = true) {
    int want = 1 << 20, got = 0;
    socklen_t len = sizeof(got);
    setsockopt(sock, SOL_SOCKET, SO_SNDBUF, &want, sizeof(want));
    setsockopt(sock, SOL_SOCKET, SO_RCVBUF, &want, sizeof(want));
    getsockopt(sock, SOL_SOCKET, SO_SNDBUF, &got, &len);
    if (verbose) std::printf("socket sndbuf=%d", got);
    getsockopt(sock, SOL_SOCKET, SO_RCVBUF, &got, &len);
    if (verbose) std::printf(" rcvbuf=%d\n", got);
}

} // namespace blast
