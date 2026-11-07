// sender.cpp -- BLAST file sender
//
// States: IDLE -> WAIT_HDR_ACK -> (SEND_BLAST -> WAIT_REC_MISS)* -> DONE
//   1. Setup:      send FILE_HDR, wait for FILE_HDR_ACK (timeout + retransmit).
//   2. Blasts:     send records [M_st, M_fin] as DATA packets, then IS_BLAST_OVER.
//                  REC_MISS lists the missing records; resend them and ask again
//                  until REC_MISS is empty (timeout + retransmit IS_BLAST_OVER).
//   3. Disconnect: after the last blast is complete, send DISCONNECT.
//
// A disk-reader thread fills the next blast's buffer while the current blast is
// on the network (two buffers), so disk reads and network sends overlap.
//
// Usage: ./sender <host> <port> <file> [options]
//   --rec 256|512|1024   record size in bytes             (default 256)
//   --m M                blast size in records, 200-10000  (default 1000)
//   --loss p             garbler drop probability 0..1     (default 0)
//   --seed s             garbler random seed               (default 1)
//   --timeout ms         control-message timeout           (default 500)
//   --adaptive           adapt the IS_BLAST_OVER timeout to measured round-trip time
//   --csv path           append one line of results to a CSV file
//   --quiet              print only the summary
#include "blast/net.h"
#include <algorithm>
#include <cerrno>
#include <cmath>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <string>
#include <thread>

using namespace blast;
namespace fs = std::filesystem;

enum class State { IDLE, WAIT_HDR_ACK, SEND_BLAST, WAIT_REC_MISS, DONE, FAILED };

struct Args {
    std::string host, path, csv;
    uint16_t port = 50000;
    double   loss = 0.0;
    uint32_t seed = 1;
    uint16_t m    = M_DEFAULT;
    uint16_t rec  = REC_SIZE;
    int      timeout_ms = TIMEOUT_MS;
    bool     adaptive = false;
    bool     quiet = false;
};

// Whole-string integer parse with a range check: "65736" for a 16-bit field,
// "12abc" or "" are rejected instead of being truncated or read as 0.
static bool parse_int(const char* s, long lo, long hi, long& out) {
    if (!s || !*s) return false;
    errno = 0;
    char* end = nullptr;
    long v = std::strtol(s, &end, 10);
    if (errno != 0 || *end != '\0' || v < lo || v > hi) return false;
    out = v;
    return true;
}
static bool parse_prob(const char* s, double& out) {
    if (!s || !*s) return false;
    errno = 0;
    char* end = nullptr;
    double v = std::strtod(s, &end);
    if (errno != 0 || *end != '\0' || !(v >= 0.0 && v < 1.0)) return false;
    out = v;
    return true;
}

static bool parse_args(int argc, char** argv, Args& a) {
    if (argc < 4) return false;
    long v;
    a.host = argv[1];
    if (!parse_int(argv[2], 1, 65535, v)) return false;
    a.port = uint16_t(v);
    a.path = argv[3];
    for (int i = 4; i < argc; i++) {
        std::string k = argv[i];
        if (k == "--adaptive") { a.adaptive = true; continue; }
        if (k == "--quiet")    { a.quiet = true; continue; }
        if (i + 1 >= argc) return false;
        const char* val = argv[++i];
        if      (k == "--loss")    { if (!parse_prob(val, a.loss)) return false; }
        else if (k == "--seed")    { if (!parse_int(val, 0, 4294967295L, v)) return false; a.seed = uint32_t(v); }
        else if (k == "--m")       { if (!parse_int(val, M_MIN, M_MAX, v)) return false; a.m = uint16_t(v); }
        else if (k == "--rec")     { if (!parse_int(val, 256, 1024, v) || !valid_rec_size(uint16_t(v))) return false; a.rec = uint16_t(v); }
        else if (k == "--timeout") { if (!parse_int(val, 1, 60000, v)) return false; a.timeout_ms = int(v); }
        else if (k == "--csv")     a.csv = val;
        else return false;
    }
    return true;
}

// ---------------------------------------------------------------------------
// Disk reader thread: reads blast after blast into a queue of at most two
// buffers. The network loop takes one, sends it, and gives the slot back.
// ---------------------------------------------------------------------------
struct BlastBuf {
    uint32_t first = 0, last = 0;      // record numbers held, inclusive
    std::vector<uint8_t> data;         // bytes of records first..last
};

class DiskReader {
    std::ifstream in_;
    uint64_t file_size_, n_recs_;
    uint16_t rs_;
    uint32_t m_;
    std::mutex mu_;
    std::condition_variable cv_;
    std::deque<BlastBuf> q_;
    bool stop_ = false, failed_ = false;
    std::thread th_;

    // Two buffers in total: the one the network thread is sending (and keeps for
    // retransmissions until the blast is confirmed) and the one being filled here.
    // The reader waits until the ready slot is taken before reading the next blast.
    void run() {
        for (uint64_t first = 1; first <= n_recs_; first += m_) {
            {
                std::unique_lock<std::mutex> lk(mu_);
                cv_.wait(lk, [&] { return q_.empty() || stop_; });
                if (stop_) return;
            }
            uint64_t last = std::min<uint64_t>(first + m_ - 1, n_recs_);
            BlastBuf b;
            b.first = uint32_t(first);
            b.last  = uint32_t(last);
            uint64_t off = record_offset(b.first, rs_);
            uint64_t end = std::min<uint64_t>(record_offset(b.last, rs_) + rs_, file_size_);
            b.data.resize(size_t(end - off));
            in_.seekg(std::streamoff(off));
            in_.read(reinterpret_cast<char*>(b.data.data()), std::streamsize(b.data.size()));
            std::lock_guard<std::mutex> lk(mu_);
            if (!in_) { failed_ = true; cv_.notify_all(); return; }
            if (stop_) return;
            q_.push_back(std::move(b));
            cv_.notify_all();
        }
    }

public:
    DiskReader(const std::string& path, uint64_t size, uint16_t rs, uint32_t m)
        : in_(path, std::ios::binary), file_size_(size), n_recs_(num_records(size, rs)), rs_(rs), m_(m) {}
    bool open() const { return bool(in_); }
    void start() { th_ = std::thread([this] { run(); }); }
    // Blocks until the next blast is read. Returns false on a read error.
    bool next(BlastBuf& out) {
        std::unique_lock<std::mutex> lk(mu_);
        cv_.wait(lk, [&] { return !q_.empty() || failed_; });
        if (q_.empty()) return false;
        out = std::move(q_.front());
        q_.pop_front();
        cv_.notify_all();
        return true;
    }
    ~DiskReader() {
        { std::lock_guard<std::mutex> lk(mu_); stop_ = true; }
        cv_.notify_all();
        if (th_.joinable()) th_.join();
    }
};

// ---------------------------------------------------------------------------
// Statistics
// ---------------------------------------------------------------------------
struct Stats {
    uint64_t data_pkts_first = 0;   // DATA packets in the first pass of each blast
    uint64_t data_pkts_retx  = 0;   // DATA packets resending missing records
    uint64_t recs_retx       = 0;   // records resent
    uint64_t repair_rounds   = 0;   // REC_MISS replies with a non-empty list
    uint64_t blasts          = 0;
    uint64_t timeouts        = 0;
    uint64_t ibo_sent        = 0;
};

// ---------------------------------------------------------------------------
// Sender
// ---------------------------------------------------------------------------
struct Sender {
    State       st = State::IDLE;
    uint32_t    xid = 0;
    uint64_t    file_size = 0;
    uint64_t    n_recs = 0;
    uint16_t    rs = REC_SIZE;
    uint16_t    m = 0;               // accepted blast size
    uint32_t    M_st = 0, M_fin = 0;
    int         retry = 0;
    std::string fail_reason;

    int         sock = -1;
    sockaddr_in peer{};
    Garbler*    g = nullptr;
    Stats       stats;

    // Round-trip estimate for --adaptive (RFC 6298 style, Karn's rule)
    bool   adaptive = false;
    int    timeout_ms = TIMEOUT_MS;
    double srtt = 0, rttvar = 0;
    bool   have_rtt = false;

    void rtt_sample(double ms) {
        if (!adaptive) return;
        if (!have_rtt) { srtt = ms; rttvar = ms / 2; have_rtt = true; }
        else {
            rttvar = 0.75 * rttvar + 0.25 * std::fabs(srtt - ms);
            srtt   = 0.875 * srtt + 0.125 * ms;
        }
        timeout_ms = rto();
    }
    int rto() const { return std::clamp(int(std::ceil(srtt + 4 * rttvar)), 50, 2000); }

    bool send(const std::vector<uint8_t>& msg) { return send_with_loss(sock, peer, msg, *g); }

    // Pack the given record ranges into DATA packets: at most recs_per_pkt(rs)
    // records and MAX_SEGS segments per packet; a range may be split across packets.
    uint64_t send_ranges(const BlastBuf& b, const std::vector<Range>& ranges) {
        const int rpp = recs_per_pkt(rs);
        std::vector<Range> segs;
        std::vector<uint8_t> payload;
        int count = 0;
        uint64_t pkts = 0;
        auto flush = [&] {
            if (segs.empty()) return;
            send(encode_data(xid, segs, payload.data(), payload.size()));
            pkts++;
            segs.clear(); payload.clear(); count = 0;
        };
        for (const Range& r : ranges) {
            uint32_t k = r.st;
            while (k <= r.end) {
                uint32_t take = std::min<uint32_t>(uint32_t(rpp - count), r.end - k + 1);
                segs.push_back({k, k + take - 1});
                for (uint32_t j = k; j < k + take; j++) {
                    const uint8_t* p = b.data.data() + size_t(j - b.first) * rs;
                    payload.insert(payload.end(), p, p + record_len(j, file_size, rs));
                }
                count += int(take);
                k += take;
                if (count == rpp || int(segs.size()) == MAX_SEGS) flush();
            }
        }
        flush();
        return pkts;
    }

    // One blast: first pass, then IS_BLAST_OVER / REC_MISS repair rounds.
    void run_blast(const BlastBuf& b, uint8_t* buf) {
        M_st = b.first; M_fin = b.last;
        st = State::SEND_BLAST;
        stats.blasts++;
        stats.data_pkts_first += send_ranges(b, {{M_st, M_fin}});

        auto ibo = encode_is_blast_over({xid, M_st, M_fin});
        auto blast_deadline = Clock::now() + std::chrono::milliseconds(BLAST_DEADLINE_MS);
        auto ask = [&] {
            send(ibo);
            stats.ibo_sent++;
            st = State::WAIT_REC_MISS;
            return Clock::now();
        };
        retry = 0;
        auto asked_at = ask();
        auto deadline = asked_at + std::chrono::milliseconds(timeout_ms);

        while (st == State::WAIT_REC_MISS) {
            if (Clock::now() >= blast_deadline) { st = State::FAILED; fail_reason = "blast deadline"; return; }
            // An expired deadline is a timeout even if packets keep arriving:
            // poll() is skipped, so irrelevant traffic cannot postpone it.
            int wait = ms_left(deadline);
            pollfd pfd{sock, POLLIN, 0};
            int rc = wait == 0 ? 0 : poll(&pfd, 1, wait);
            if (rc < 0) {
                if (errno == EINTR) continue;
                std::perror("poll"); st = State::FAILED; fail_reason = "poll error"; return;
            }
            if (rc == 0) {                                   // event: timeout
                stats.timeouts++;
                if (retry == MAX_RETRIES) { st = State::FAILED; fail_reason = "no REC_MISS reply"; return; }
                retry++;
                if (adaptive && have_rtt)                        // back off, but only up to 4x the
                    timeout_ms = std::min(timeout_ms * 2, 4 * rto());   // estimate: losses here are
                                                                        // random, not congestion
                asked_at = ask();
                deadline = asked_at + std::chrono::milliseconds(timeout_ms);
                continue;
            }

            sockaddr_in from{};
            socklen_t flen = sizeof(from);
            ssize_t n = recvfrom(sock, buf, MAX_DGRAM, 0, reinterpret_cast<sockaddr*>(&from), &flen);
            if (n <= 0 || !same_peer(from, peer)) continue;
            auto rm = decode_rec_miss(buf, size_t(n));          // event: REC_MISS?
            if (!rm || rm->xid != xid || rm->first != M_st || rm->last != M_fin) continue;   // stale/other

            if (retry == 0)                                     // Karn: only unambiguous samples
                rtt_sample(std::chrono::duration<double, std::milli>(Clock::now() - asked_at).count());
            else if (adaptive && have_rtt)
                timeout_ms = rto();                             // a reply arrived: undo the backoff

            if (rm->ranges.empty()) { st = State::SEND_BLAST; return; }   // blast complete

            stats.repair_rounds++;
            stats.recs_retx += records_in(rm->ranges);
            st = State::SEND_BLAST;
            stats.data_pkts_retx += send_ranges(b, rm->ranges);
            retry = 0;
            asked_at = ask();
            deadline = asked_at + std::chrono::milliseconds(timeout_ms);
        }
    }
};

static void append_csv(const std::string& path, const Args& a, const Sender& s,
                       const std::string& name, double elapsed_s, double mbps) {
    bool fresh = !fs::exists(path);
    std::FILE* f = std::fopen(path.c_str(), "a");
    if (!f) { std::perror("csv"); return; }
    if (fresh)
        std::fprintf(f, "file,size_bytes,rec_size,m,loss,seed,timeout_ms,adaptive,result,elapsed_s,"
                        "throughput_mbps,data_pkts_first,data_pkts_retx,recs_retx,repair_rounds,"
                        "ibo_sent,timeouts,pkts_sent,pkts_dropped\n");
    uint64_t sent = 0, dropped = 0;
    for (int t = 1; t <= MSG_TYPES; t++) { sent += s.g->attempts[t]; dropped += s.g->drops[t]; }
    std::fprintf(f, "%s,%llu,%u,%u,%.3f,%u,%d,%d,%s,%.4f,%.3f,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n",
                 name.c_str(), (unsigned long long)s.file_size, s.rs, s.m, a.loss, a.seed, a.timeout_ms,
                 a.adaptive ? 1 : 0, s.st == State::DONE ? "ok" : "failed", elapsed_s, mbps,
                 (unsigned long long)s.stats.data_pkts_first, (unsigned long long)s.stats.data_pkts_retx,
                 (unsigned long long)s.stats.recs_retx, (unsigned long long)s.stats.repair_rounds,
                 (unsigned long long)s.stats.ibo_sent, (unsigned long long)s.stats.timeouts,
                 (unsigned long long)sent, (unsigned long long)dropped);
    std::fclose(f);
}

int main(int argc, char** argv) {
    Args args;
    if (!parse_args(argc, argv, args)) {
        std::fprintf(stderr,
            "usage: %s <host> <port> <file> [--rec 256|512|1024] [--m 200..10000] [--loss p]\n"
            "          [--seed s] [--timeout ms] [--adaptive] [--csv path] [--quiet]\n", argv[0]);
        return 2;
    }

    // ---- IDLE: open file and initialize ----
    Sender s;
    s.rs = args.rec;
    s.timeout_ms = args.timeout_ms;
    s.adaptive = args.adaptive;
    std::error_code ec;
    s.file_size = fs::file_size(args.path, ec);
    if (ec || s.file_size == 0) { std::fprintf(stderr, "cannot use file %s\n", args.path.c_str()); return 1; }
    s.n_recs = num_records(s.file_size, s.rs);
    if (s.n_recs > UINT32_MAX) { std::fprintf(stderr, "file too large for 32-bit record numbers\n"); return 1; }
    std::string name = fs::path(args.path).filename().string();
    if (name.empty() || name.size() > 255) { std::fprintf(stderr, "bad file name\n"); return 1; }

    if (!resolve(args.host.c_str(), args.port, s.peer)) { std::fprintf(stderr, "cannot resolve %s\n", args.host.c_str()); return 1; }
    s.sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (s.sock < 0) { std::perror("socket"); return 1; }
    set_socket_buffers(s.sock, !args.quiet);

    std::random_device rd;
    s.xid = rd();
    Garbler g(args.loss, args.seed);
    s.g = &g;

    auto hdr = encode_file_hdr({s.xid, s.file_size, s.rs, args.m, name});
    auto t_start = Clock::now();   // elapsed time starts at the first FILE_HDR attempt

    // ---- IDLE -> WAIT_HDR_ACK ----
    if (!s.send(hdr)) { std::perror("sendto"); return 1; }
    s.st = State::WAIT_HDR_ACK;
    s.retry = 0;
    auto sent_at = Clock::now();
    auto deadline = sent_at + std::chrono::milliseconds(args.timeout_ms);

    uint8_t buf[MAX_DGRAM];
    while (s.st == State::WAIT_HDR_ACK) {
        int wait = ms_left(deadline);                    // expired deadline = timeout,
        pollfd pfd{s.sock, POLLIN, 0};                   // even with packets waiting
        int rc = wait == 0 ? 0 : poll(&pfd, 1, wait);
        if (rc < 0) { if (errno == EINTR) continue; std::perror("poll"); s.st = State::FAILED; s.fail_reason = "poll error"; break; }

        if (rc == 0) {                                   // event: timeout
            s.stats.timeouts++;
            if (s.retry == MAX_RETRIES) { s.st = State::FAILED; s.fail_reason = "setup timeout"; break; }
            s.send(hdr);                                 // same FILE_HDR, same xid
            s.retry++;
            sent_at = Clock::now();
            deadline = sent_at + std::chrono::milliseconds(args.timeout_ms);
            continue;
        }

        sockaddr_in from{};
        socklen_t flen = sizeof(from);
        ssize_t n = recvfrom(s.sock, buf, sizeof(buf), 0, reinterpret_cast<sockaddr*>(&from), &flen);
        if (n <= 0) continue;
        if (!same_peer(from, s.peer)) continue;          // wrong peer: discard, deadline unchanged

        auto ack = decode_file_hdr_ack(buf, size_t(n));   // event: FILE_HDR_ACK?
        if (!ack || ack->xid != s.xid) continue;
        if (ack->rec_size != s.rs || ack->m < M_MIN || ack->m > args.m) continue;

        if (s.retry == 0)
            s.rtt_sample(std::chrono::duration<double, std::milli>(Clock::now() - sent_at).count());
        s.m  = ack->m;                                    // valid ACK: blast size agreed
        s.st = State::SEND_BLAST;
    }

    double setup_ms = std::chrono::duration<double, std::milli>(Clock::now() - t_start).count();
    if (!args.quiet && s.st != State::FAILED)
        std::printf("setup OK in %.1f ms: xid=%08x file=%s size=%llu records=%llu rec=%u M=%u rec/pkt=%d\n",
                    setup_ms, s.xid, name.c_str(), (unsigned long long)s.file_size,
                    (unsigned long long)s.n_recs, s.rs, s.m, recs_per_pkt(s.rs));

    // ---- Blasts ----
    if (s.st == State::SEND_BLAST) {
        DiskReader reader(args.path, s.file_size, s.rs, s.m);
        if (!reader.open()) { s.st = State::FAILED; s.fail_reason = "cannot open file"; }
        else {
            reader.start();
            BlastBuf b;
            uint32_t blasts_total = uint32_t((s.n_recs + s.m - 1) / s.m);
            for (uint32_t i = 0; i < blasts_total && s.st != State::FAILED; i++) {
                if (!reader.next(b)) { s.st = State::FAILED; s.fail_reason = "disk read error"; break; }
                s.run_blast(b, buf);
                if (!args.quiet && s.st != State::FAILED)
                    std::printf("blast %u/%u [%u,%u] complete\n", i + 1, blasts_total, b.first, b.last);
            }
            if (s.st != State::FAILED) s.st = State::DONE;
        }
    }
    double elapsed_s = std::chrono::duration<double>(Clock::now() - t_start).count();

    // ---- Disconnect: not acknowledged, so send a few copies; the receiver
    //      also lingers and answers a repeated final IS_BLAST_OVER. ----
    if (s.st == State::DONE) {
        auto bye = encode_disconnect(s.xid);
        for (int i = 0; i < 3; i++) s.send(bye);
    }

    // ---- Summary ----
    double mbps = s.st == State::DONE ? double(s.file_size) * 8 / elapsed_s / 1e6 : 0.0;
    uint64_t sent = 0, dropped = 0;
    for (int t = 1; t <= MSG_TYPES; t++) { sent += g.attempts[t]; dropped += g.drops[t]; }

    if (s.st == State::DONE)
        std::printf("BLAST sender: DONE %s %llu bytes in %.3f s = %.2f Mbps (rec=%u M=%u loss=%.2f)\n",
                    name.c_str(), (unsigned long long)s.file_size, elapsed_s, mbps, s.rs, s.m, args.loss);
    else
        std::printf("BLAST sender: FAILED (%s) after %.3f s\n", s.fail_reason.c_str(), elapsed_s);
    std::printf("blasts=%llu repair_rounds=%llu data_pkts=%llu+%llu retx records_retx=%llu timeouts=%llu "
                "sent=%llu dropped=%llu%s\n",
                (unsigned long long)s.stats.blasts, (unsigned long long)s.stats.repair_rounds,
                (unsigned long long)s.stats.data_pkts_first, (unsigned long long)s.stats.data_pkts_retx,
                (unsigned long long)s.stats.recs_retx, (unsigned long long)s.stats.timeouts,
                (unsigned long long)sent, (unsigned long long)dropped,
                args.adaptive ? (" final_timeout_ms=" + std::to_string(s.timeout_ms)).c_str() : "");
    if (!args.quiet)
        for (int t = 1; t <= MSG_TYPES; t++)
            if (g.attempts[t])
                std::printf("  %-14s attempts=%llu drops=%llu\n", type_name(t),
                            (unsigned long long)g.attempts[t], (unsigned long long)g.drops[t]);

    if (!args.csv.empty()) append_csv(args.csv, args, s, name, elapsed_s, mbps);
    close(s.sock);
    return s.st == State::DONE ? 0 : 1;
}
