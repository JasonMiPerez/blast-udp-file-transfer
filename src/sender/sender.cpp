// sender.cpp -- BLAST file sender
// Current stage: connection setup (IDLE -> WAIT_HDR_ACK -> SEND_BLAST).
// The blast loop (SEND_BLAST / WAIT_REC_MISS) is the next step.
//
// Usage: ./sender <host> <port> <file> [--loss p] [--seed s] [--m M]
#include "blast/net.h"
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>

using namespace blast;
namespace fs = std::filesystem;

enum class State { IDLE, WAIT_HDR_ACK, SEND_BLAST, WAIT_REC_MISS, DONE, FAILED };

struct Args {
    std::string host, path;
    uint16_t port = 50000;
    double   loss = 0.0;
    uint32_t seed = 1;
    uint16_t m    = M_DEFAULT;
};

static bool parse_args(int argc, char** argv, Args& a) {
    if (argc < 4) return false;
    a.host = argv[1];
    a.port = uint16_t(std::atoi(argv[2]));
    a.path = argv[3];
    for (int i = 4; i + 1 < argc; i += 2) {
        if (!std::strcmp(argv[i], "--loss"))      a.loss = std::atof(argv[i + 1]);
        else if (!std::strcmp(argv[i], "--seed")) a.seed = uint32_t(std::strtoul(argv[i + 1], nullptr, 10));
        else if (!std::strcmp(argv[i], "--m"))    a.m    = uint16_t(std::atoi(argv[i + 1]));
        else return false;
    }
    return a.loss >= 0.0 && a.loss <= 1.0 && a.m >= M_MIN && a.m <= M_MAX;
}

// Sender state tuple {st, xid, M_st, M_fin, next, retry} plus setup info
struct Sender {
    State       st = State::IDLE;
    uint32_t    xid = 0;
    uint64_t    file_size = 0;
    uint64_t    n_recs = 0;
    uint16_t    m = 0;               // accepted blast size
    uint32_t    M_st = 0, M_fin = 0, next = 0;
    int         retry = 0;
    uint64_t    timeouts = 0;
    std::string fail_reason;
};

int main(int argc, char** argv) {
    Args args;
    if (!parse_args(argc, argv, args)) {
        std::fprintf(stderr, "usage: %s <host> <port> <file> [--loss p] [--seed s] [--m 200..1000]\n", argv[0]);
        return 2;
    }

    // ---- IDLE: open file and initialize ----
    Sender s;
    std::error_code ec;
    s.file_size = fs::file_size(args.path, ec);
    if (ec || s.file_size == 0) { std::fprintf(stderr, "cannot use file %s\n", args.path.c_str()); return 1; }
    s.n_recs = num_records(s.file_size);
    if (s.n_recs > UINT32_MAX) { std::fprintf(stderr, "file too large for 32-bit record numbers\n"); return 1; }
    std::string name = fs::path(args.path).filename().string();
    if (name.empty() || name.size() > 255) { std::fprintf(stderr, "bad file name\n"); return 1; }

    std::ifstream in(args.path, std::ios::binary);
    if (!in) { std::fprintf(stderr, "cannot open %s\n", args.path.c_str()); return 1; }

    sockaddr_in peer{};
    if (!resolve(args.host.c_str(), args.port, peer)) { std::fprintf(stderr, "cannot resolve %s\n", args.host.c_str()); return 1; }
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0) { std::perror("socket"); return 1; }
    set_socket_buffers(sock);

    std::random_device rd;
    s.xid = rd();
    Garbler g(args.loss, args.seed);

    auto hdr = encode_file_hdr({s.xid, s.file_size, REC_SIZE, args.m, name});
    auto t_start = Clock::now();   // elapsed time starts at the first FILE_HDR attempt

    // ---- IDLE -> WAIT_HDR_ACK ----
    if (!send_with_loss(sock, peer, hdr, g)) { std::perror("sendto"); return 1; }
    s.st = State::WAIT_HDR_ACK;
    s.retry = 0;
    auto deadline = Clock::now() + std::chrono::milliseconds(TIMEOUT_MS);

    uint8_t buf[MAX_DGRAM];
    while (s.st == State::WAIT_HDR_ACK) {
        pollfd pfd{sock, POLLIN, 0};
        int rc = poll(&pfd, 1, ms_left(deadline));
        if (rc < 0) { if (errno == EINTR) continue; std::perror("poll"); s.st = State::FAILED; s.fail_reason = "poll error"; break; }

        if (rc == 0) {                                   // event: timeout
            s.timeouts++;
            if (s.retry == MAX_RETRIES) { s.st = State::FAILED; s.fail_reason = "setup timeout"; break; }
            send_with_loss(sock, peer, hdr, g);          // same FILE_HDR, same xid
            s.retry++;
            deadline = Clock::now() + std::chrono::milliseconds(TIMEOUT_MS);
            continue;
        }

        sockaddr_in from{};
        socklen_t flen = sizeof(from);
        ssize_t n = recvfrom(sock, buf, sizeof(buf), 0, reinterpret_cast<sockaddr*>(&from), &flen);
        if (n <= 0) continue;
        if (!same_peer(from, peer)) continue;            // wrong peer: discard, deadline unchanged

        auto ack = decode_file_hdr_ack(buf, size_t(n));   // event: FILE_HDR_ACK?
        if (!ack || ack->xid != s.xid) continue;
        if (ack->rec_size != REC_SIZE || ack->m < M_MIN || ack->m > args.m) continue;

        // valid ACK: initialize blast state
        s.m     = ack->m;
        s.M_st  = 1;
        s.M_fin = uint32_t(std::min<uint64_t>(s.m, s.n_recs));
        s.next  = s.M_st;
        s.st    = State::SEND_BLAST;
    }

    double setup_ms = std::chrono::duration<double, std::milli>(Clock::now() - t_start).count();

    if (s.st == State::FAILED) {
        std::printf("BLAST sender: FAILED (%s) after %.1f ms\n", s.fail_reason.c_str(), setup_ms);
    } else {
        std::printf("BLAST sender: setup OK in %.1f ms\n", setup_ms);
        std::printf("xid=%08x file=%s size=%llu records=%llu accepted_M=%u first_blast=[%u,%u]\n",
                    s.xid, name.c_str(), (unsigned long long)s.file_size,
                    (unsigned long long)s.n_recs, s.m, s.M_st, s.M_fin);
        std::printf("next step: SEND_BLAST (not implemented yet)\n");
    }
    std::printf("loss=%.2f seed=%u timeouts=%llu\n", args.loss, args.seed, (unsigned long long)s.timeouts);
    for (int t = 1; t <= 5; t++)
        if (g.attempts[t])
            std::printf("%-14s attempts=%llu drops=%llu\n", type_name(t),
                        (unsigned long long)g.attempts[t], (unsigned long long)g.drops[t]);

    close(sock);
    return s.st == State::FAILED ? 1 : 0;
}
