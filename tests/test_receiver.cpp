// test_receiver.cpp -- TEST STUB ONLY; the production receiver is in src/receiver/receiver.cpp.
// Answers FILE_HDR with FILE_HDR_ACK so the sender's setup phase can be tested alone.
//
// Usage: ./test_receiver [port] [--drop-acks N] [--cap-m M]
//   --drop-acks N : silently drop the first N ACKs (tests sender retransmission)
//   --cap-m M     : accept at most M records per blast (tests M negotiation)
#include "blast/net.h"
#include <cstdlib>
#include <cstring>

using namespace blast;

int main(int argc, char** argv) {
    uint16_t port = 50000;
    int drop_acks = 0;
    uint16_t cap_m = M_MAX;
    int i = 1;
    if (argc > 1 && argv[1][0] != '-') port = uint16_t(std::atoi(argv[i++]));
    for (; i + 1 < argc; i += 2) {
        if (!std::strcmp(argv[i], "--drop-acks")) drop_acks = std::atoi(argv[i + 1]);
        else if (!std::strcmp(argv[i], "--cap-m")) cap_m = uint16_t(std::atoi(argv[i + 1]));
    }

    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);
    if (bind(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) { std::perror("bind"); return 1; }
    std::printf("test_receiver listening on %u (drop first %d ACKs, cap M=%u)\n", port, drop_acks, cap_m);
    std::fflush(stdout);

    uint8_t buf[MAX_DGRAM];
    for (;;) {
        sockaddr_in from{};
        socklen_t flen = sizeof(from);
        ssize_t n = recvfrom(sock, buf, sizeof(buf), 0, reinterpret_cast<sockaddr*>(&from), &flen);
        if (n <= 0) continue;
        auto h = decode_file_hdr(buf, size_t(n));
        if (!h || !valid_rec_size(h->rec_size) || h->m < M_MIN || h->m > M_MAX) {
            std::printf("ignored %zd-byte invalid/non-FILE_HDR packet\n", n); continue;
        }

        uint16_t m = std::min(h->m, cap_m);
        std::printf("FILE_HDR xid=%08x name=%s size=%llu rec=%u M=%u -> ACK M=%u",
                    h->xid, h->name.c_str(), (unsigned long long)h->file_size, h->rec_size, h->m, m);
        if (drop_acks > 0) { drop_acks--; std::printf(" (dropped)\n"); std::fflush(stdout); continue; }
        std::printf("\n"); std::fflush(stdout);

        auto ack = encode_file_hdr_ack({h->xid, h->rec_size, m});
        sendto(sock, ack.data(), ack.size(), 0, reinterpret_cast<sockaddr*>(&from), flen);
    }
}
