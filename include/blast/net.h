// net.h -- shared UDP helpers and the garbler (proposal Section 8)
#pragma once
#include "blast/protocol.h"
#include <array>
#include <chrono>
#include <algorithm>
#include <cerrno>
#include <climits>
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
    std::array<uint64_t, MSG_TYPES + 1> sent{};
    std::array<uint64_t, MSG_TYPES + 1> errors{};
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
    bool ok = n == ssize_t(msg.size());
    if (t >= 1 && t <= MSG_TYPES) {
        if (ok) g.sent[t]++; else g.errors[t]++;
    }
    return ok;
}

inline int ms_left(Clock::time_point deadline) {
    auto d = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()).count();
    return int(std::clamp<decltype(d)>(d, 0, INT_MAX));
}

enum class SendResult { SENT, DROPPED, ERROR, TIMED_OUT, CANCELLED };

// Draw loss once per protocol attempt. An interrupted/would-block send retries
// the same datagram without drawing loss again or inflating attempt counters.
inline SendResult send_with_loss_until(int sock, const sockaddr_in& to,
        const std::vector<uint8_t>& msg, Garbler& g, Clock::time_point deadline,
        bool (*cancelled)() = nullptr) {
    if (cancelled && cancelled()) return SendResult::CANCELLED;
    if (Clock::now() >= deadline) return SendResult::TIMED_OUT;
    int t = msg.empty() ? 0 : msg[0];
    if (t < 1 || t > MSG_TYPES || msg.size() > UDP_PAYLOAD_MAX) {
        errno = EINVAL;
        return SendResult::ERROR;
    }
    g.attempts[t]++;
    if (g.drop(g.rng)) { g.drops[t]++; return SendResult::DROPPED; }
    for (;;) {
        if (cancelled && cancelled()) return SendResult::CANCELLED;
        if (Clock::now() >= deadline) return SendResult::TIMED_OUT;
        ssize_t n = sendto(sock, msg.data(), msg.size(), MSG_DONTWAIT,
                          reinterpret_cast<const sockaddr*>(&to), sizeof(to));
        if (n == ssize_t(msg.size())) { g.sent[t]++; return SendResult::SENT; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            pollfd pfd{sock, POLLOUT, 0};
            int rc = poll(&pfd, 1, std::min(ms_left(deadline), 50));
            if (rc >= 0 && !(pfd.revents & (POLLERR | POLLHUP | POLLNVAL))) continue;
            if (rc < 0 && errno == EINTR) continue;
            if (rc >= 0) errno = EIO;
        } else if (n >= 0) {
            errno = EIO;
        }
        g.errors[t]++;
        return SendResult::ERROR;
    }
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
