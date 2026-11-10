// BLAST sender: setup, buffered blasts, bounded repairs, and best-effort teardown.
#include "blast/net.h"
#include <cmath>
#include <condition_variable>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

using namespace blast;
namespace fs = std::filesystem;
using Milliseconds = std::chrono::milliseconds;

static volatile std::sig_atomic_t stop_requested = 0;
static void on_signal(int) { stop_requested = 1; }
static bool cancelled() { return stop_requested != 0; }

enum class State { PREPARE, WAIT_HEADER_ACK, WAIT_BUFFER, SEND_BATCH,
                   WAIT_REPORT, DISCONNECT, DONE, FAILED };

struct Args {
    std::string host, path, csv;
    uint16_t port = 50000, m = M_DEFAULT, rec = REC_SIZE;
    double loss = 0;
    uint32_t seed = 1;
    int timeout_ms = TIMEOUT_MS;
    int blast_timeout_ms = BLAST_DEADLINE_MS;
    int session_timeout_ms = 300000;
    bool adaptive = false, quiet = false;
};

static bool parse_int(const char* text, long low, long high, long& out) {
    if (!text || !*text) return false;
    errno = 0;
    char* end = nullptr;
    long value = std::strtol(text, &end, 10);
    if (errno || end == text || *end || value < low || value > high) return false;
    out = value;
    return true;
}

static bool parse_args(int argc, char** argv, Args& a) {
    if (argc < 4) return false;
    long value;
    a.host = argv[1];
    if (!parse_int(argv[2], 1, 65535, value)) return false;
    a.port = uint16_t(value);
    a.path = argv[3];
    for (int i = 4; i < argc; ++i) {
        std::string key = argv[i];
        if (key == "--adaptive") { a.adaptive = true; continue; }
        if (key == "--quiet") { a.quiet = true; continue; }
        if (++i == argc) return false;
        const char* text = argv[i];
        if (key == "--csv") a.csv = text;
        else if (key == "--loss") {
            errno = 0;
            char* end = nullptr;
            a.loss = std::strtod(text, &end);
            if (errno || end == text || *end || !(a.loss >= 0 && a.loss < 1)) return false;
        } else if (key == "--seed") {
            if (!parse_int(text, 0, 4294967295L, value)) return false;
            a.seed = uint32_t(value);
        } else if (key == "--m") {
            if (!parse_int(text, M_MIN, M_MAX, value)) return false;
            a.m = uint16_t(value);
        } else if (key == "--rec") {
            if (!parse_int(text, 256, 1024, value) || !valid_rec_size(uint16_t(value))) return false;
            a.rec = uint16_t(value);
        } else if (key == "--timeout") {
            if (!parse_int(text, 1, 60000, value)) return false;
            a.timeout_ms = int(value);
        } else if (key == "--blast-timeout" || key == "--session-timeout") {
            if (!parse_int(text, 1, 3600000, value)) return false;
            (key == "--blast-timeout" ? a.blast_timeout_ms : a.session_timeout_ms) = int(value);
        } else return false;
    }
    return true;
}

static void usage(const char* program) {
    std::printf("usage: %s <host> <port> <file> [options]\n"
        "  --rec 256|512|1024   record bytes (default 256)\n"
        "  --m 200..10000      records per blast (default 1000)\n"
        "  --loss p            outgoing drop probability, 0 <= p < 1\n"
        "  --seed n            garbler seed (default 1)\n"
        "  --timeout ms        control timeout (default 500)\n"
        "  --blast-timeout ms  absolute per-blast limit (default 60000)\n"
        "  --session-timeout ms absolute transfer limit (default 300000)\n"
        "  --adaptive          experimental adaptive control timeout\n"
        "  --csv path          append results to CSV\n"
        "  --quiet             print only summary and warnings\n", program);
}

struct BlastBuf {
    uint32_t first = 0, last = 0;
    std::vector<uint8_t> data;
};

class DiskReader {
    std::ifstream input_;
    uint64_t size_, records_;
    uint16_t rec_, m_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::deque<BlastBuf> ready_;
    bool stopping_ = false, done_ = false;
    std::string error_;
    std::thread worker_;

    void run() {
        try {
            for (uint64_t first = 1; first <= records_; first += m_) {
                {
                    std::unique_lock<std::mutex> lock(mutex_);
                    changed_.wait(lock, [&] { return ready_.empty() || stopping_; });
                    if (stopping_) return;
                }
                // One ready/filling slot plus the network's retained buffer.
                BlastBuf b;
                b.first = uint32_t(first);
                b.last = uint32_t(std::min(first + m_ - 1, records_));
                uint64_t offset = record_offset(b.first, rec_);
                uint64_t end = std::min(record_offset(b.last, rec_) + rec_, size_);
                b.data.resize(size_t(end - offset));
                input_.seekg(std::streamoff(offset));
                input_.read(reinterpret_cast<char*>(b.data.data()), std::streamsize(b.data.size()));
                if (!input_) throw std::runtime_error("disk read error (input may have changed)");
                std::lock_guard<std::mutex> lock(mutex_);
                if (stopping_) return;
                ready_.push_back(std::move(b));
                changed_.notify_all();
            }
            std::lock_guard<std::mutex> lock(mutex_);
            done_ = true;
            changed_.notify_all();
        } catch (const std::exception& e) {
            std::lock_guard<std::mutex> lock(mutex_);
            error_ = e.what();
            changed_.notify_all();
        }
    }

public:
    DiskReader(const std::string& path, uint64_t size, uint16_t rec, uint16_t m)
        : input_(path, std::ios::binary), size_(size), records_(num_records(size, rec)), rec_(rec), m_(m) {}
    bool open() const { return bool(input_); }
    void start() { worker_ = std::thread([this] { run(); }); }
    std::string error() {
        std::lock_guard<std::mutex> lock(mutex_);
        return error_;
    }
    bool next(BlastBuf& out, Clock::time_point deadline) {
        std::unique_lock<std::mutex> lock(mutex_);
        for (;;) {
            if (cancelled() || Clock::now() >= deadline || stopping_ || !error_.empty()) return false;
            if (!ready_.empty()) {
                out = std::move(ready_.front());
                ready_.pop_front();
                changed_.notify_all();
                return true;
            }
            if (done_) return false;
            changed_.wait_until(lock, std::min(deadline, Clock::now() + Milliseconds(50)),
                [&] { return stopping_ || !error_.empty() || !ready_.empty() || done_; });
        }
    }
    void stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        changed_.notify_all();
        if (worker_.joinable()) worker_.join();
    }
    ~DiskReader() { stop(); }
};

struct Stats {
    uint64_t data_pkts_first = 0, data_pkts_retx = 0, recs_retx = 0;
    uint64_t repair_rounds = 0, blasts = 0, timeouts = 0, ibo_sent = 0;
};

struct Sender {
    State state = State::PREPARE;
    int sock = -1;
    sockaddr_in peer{};
    Garbler& garbler;
    const Args& args;
    std::unique_ptr<DiskReader> reader;
    Stats stats;
    uint32_t xid = 0;
    uint64_t file_size = 0, records = 0;
    uint16_t rec = REC_SIZE, m = 0;
    std::string name, failure_reason, teardown_warning;
    Clock::time_point started_at{}, finished_at{}, session_deadline{}, blast_deadline{};
    bool started = false, blast_active = false;
    double srtt = 0, rttvar = 0;
    bool have_rtt = false;
    int timeout_ms;

    Sender(const Args& a, Garbler& g) : garbler(g), args(a), rec(a.rec), timeout_ms(a.timeout_ms) {}
    ~Sender() { reader.reset(); if (sock >= 0) close(sock); }

    bool fail(const std::string& reason) {
        if (state != State::FAILED) {
            failure_reason = reason;
            finished_at = Clock::now();
            state = State::FAILED;
        }
        return false;
    }
    Clock::time_point active_deadline() const {
        return blast_active ? std::min(session_deadline, blast_deadline) : session_deadline;
    }
    bool guard() {
        if (state == State::FAILED) return false;
        if (cancelled()) return fail("cancelled");
        if (reader) {
            auto error = reader->error();
            if (!error.empty()) return fail(error);
        }
        auto now = Clock::now();
        if (now >= session_deadline) return fail("session deadline");
        if (blast_active && now >= blast_deadline) return fail("blast deadline");
        return true;
    }
    int rto() const { return std::clamp(int(std::ceil(srtt + 4 * rttvar)), 50, 2000); }
    void rtt_sample(double ms) {
        if (!args.adaptive) return;
        if (!have_rtt) { srtt = ms; rttvar = ms / 2; have_rtt = true; }
        else {
            rttvar = .75 * rttvar + .25 * std::fabs(srtt - ms);
            srtt = .875 * srtt + .125 * ms;
        }
        timeout_ms = rto();
    }
    bool send(const std::vector<uint8_t>& packet) {
        if (!guard()) return false;
        auto result = send_with_loss_until(sock, peer, packet, garbler, active_deadline(), cancelled);
        if (result == SendResult::SENT || result == SendResult::DROPPED) return true;
        if (result == SendResult::ERROR) return fail("sendto: " + std::string(std::strerror(errno)));
        if (!guard()) return false;
        return fail("send deadline");
    }

    enum class Reply { PACKET, TIMEOUT, FAILED };
    Reply wait_reply(Clock::time_point request_deadline, uint8_t* bytes, size_t& length) {
        for (;;) {
            if (!guard()) return Reply::FAILED;
            if (Clock::now() >= request_deadline) return Reply::TIMEOUT;
            auto deadline = std::min(request_deadline, active_deadline());
            pollfd pfd{sock, POLLIN, 0};
            int rc = poll(&pfd, 1, std::min(ms_left(deadline), 50));
            if (rc < 0) {
                if (errno == EINTR) continue;
                fail("poll: " + std::string(std::strerror(errno)));
                return Reply::FAILED;
            }
            if (!guard()) return Reply::FAILED;
            if (Clock::now() >= request_deadline) return Reply::TIMEOUT;
            if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) {
                fail("socket poll error");
                return Reply::FAILED;
            }
            if (!(pfd.revents & POLLIN)) continue;
            sockaddr_in from{};
            iovec data{bytes, MAX_DGRAM};
            msghdr message{};
            message.msg_name = &from;
            message.msg_namelen = sizeof(from);
            message.msg_iov = &data;
            message.msg_iovlen = 1;
            ssize_t n = recvmsg(sock, &message, MSG_DONTWAIT);
            if (n < 0) {
                if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
                fail("recvmsg: " + std::string(std::strerror(errno)));
                return Reply::FAILED;
            }
            if (!guard()) return Reply::FAILED;
            if (Clock::now() >= request_deadline) return Reply::TIMEOUT;
            if (message.msg_flags & MSG_TRUNC || n > ssize_t(UDP_PAYLOAD_MAX) || !same_peer(from, peer)) continue;
            length = size_t(n);
            return Reply::PACKET;
        }
    }

    bool setup() {
        auto header = encode_file_hdr({xid, file_size, rec, args.m, name});
        started_at = Clock::now();
        started = true;
        session_deadline = started_at + Milliseconds(args.session_timeout_ms);
        if (!send(header)) return false;
        state = State::WAIT_HEADER_ACK;
        int retry = 0;
        auto sent_at = Clock::now();
        auto deadline = sent_at + Milliseconds(args.timeout_ms);
        uint8_t bytes[MAX_DGRAM];
        for (;;) {
            size_t length = 0;
            auto event = wait_reply(deadline, bytes, length);
            if (event == Reply::FAILED) return false;
            if (event == Reply::TIMEOUT) {
                ++stats.timeouts;
                if (retry == MAX_RETRIES) return fail("setup timeout");
                ++retry;
                if (!send(header)) return false;
                sent_at = Clock::now();
                deadline = sent_at + Milliseconds(args.timeout_ms);
                continue;
            }
            auto ack = decode_file_hdr_ack(bytes, length);
            if (!ack || ack->xid != xid || ack->rec_size != rec || ack->m < M_MIN || ack->m > args.m) continue;
            if (retry == 0) rtt_sample(std::chrono::duration<double, std::milli>(Clock::now() - sent_at).count());
            m = ack->m;
            state = State::WAIT_BUFFER;
            blast_active = true;
            blast_deadline = Clock::now() + Milliseconds(args.blast_timeout_ms);
            return true;
        }
    }

    bool send_ranges(const BlastBuf& b, const std::vector<Range>& ranges, bool repair) {
        state = State::SEND_BATCH;
        const int cap = recs_per_pkt(rec);
        std::vector<Range> segments;
        std::vector<uint8_t> payload;
        int count = 0;
        auto flush = [&] {
            if (segments.empty()) return true;
            if (!send(encode_data(xid, segments, payload.data(), payload.size()))) return false;
            if (repair) { ++stats.data_pkts_retx; stats.recs_retx += count; }
            else ++stats.data_pkts_first;
            segments.clear(); payload.clear(); count = 0;
            return true;
        };
        for (const auto& range : ranges) {
            // The cursor may advance one past UINT32_MAX after the final record.
            uint64_t cursor = range.st;
            while (cursor <= range.end) {
                if (!guard()) return false;
                uint64_t take = std::min<uint64_t>(cap - count, uint64_t(range.end) - cursor + 1);
                segments.push_back({uint32_t(cursor), uint32_t(cursor + take - 1)});
                for (uint64_t record = cursor; record < cursor + take; ++record) {
                    size_t offset = size_t(record - b.first) * rec;
                    size_t size = record_len(uint32_t(record), file_size, rec);
                    if (offset > b.data.size() || size > b.data.size() - offset) return fail("invalid buffer interval");
                    const uint8_t* p = b.data.data() + offset;
                    payload.insert(payload.end(), p, p + size);
                }
                cursor += take;
                count += int(take);
                if (count == cap || segments.size() == MAX_SEGS) if (!flush()) return false;
            }
        }
        return flush();
    }

    bool run_blast(const BlastBuf& b) {
        ++stats.blasts;
        if (!send_ranges(b, {{b.first, b.last}}, false)) return false;
        auto query = encode_is_blast_over({xid, b.first, b.last});
        auto ask = [&] {
            if (!send(query)) return false;
            ++stats.ibo_sent;
            state = State::WAIT_REPORT;
            return true;
        };
        if (!ask()) return false;
        int retry = 0;
        bool first_query = true;
        auto asked_at = Clock::now();
        auto deadline = asked_at + Milliseconds(timeout_ms);
        uint8_t bytes[MAX_DGRAM];
        for (;;) {
            size_t length = 0;
            auto event = wait_reply(deadline, bytes, length);
            if (event == Reply::FAILED) return false;
            if (event == Reply::TIMEOUT) {
                ++stats.timeouts;
                if (retry == MAX_RETRIES) return fail("no REC_MISS reply");
                ++retry;
                if (args.adaptive && have_rtt) timeout_ms = std::min(timeout_ms * 2, 4 * rto());
                if (!ask()) return false;
                asked_at = Clock::now();
                deadline = asked_at + Milliseconds(timeout_ms);
                continue;
            }
            auto report = decode_rec_miss(bytes, length);
            if (!report || report->xid != xid || report->first != b.first || report->last != b.last) continue;
            // Repair queries share the same wire identity; their replies cannot
            // provide an unambiguous RTT sample. Sample only the first query.
            if (first_query && retry == 0)
                rtt_sample(std::chrono::duration<double, std::milli>(Clock::now() - asked_at).count());
            else if (args.adaptive && have_rtt) timeout_ms = rto();
            if (report->ranges.empty()) {
                if (b.last == records) {
                    finished_at = Clock::now();
                    blast_active = false;
                    state = State::DISCONNECT;
                } else {
                    state = State::WAIT_BUFFER;
                    blast_deadline = Clock::now() + Milliseconds(args.blast_timeout_ms);
                }
                return true;
            }
            ++stats.repair_rounds;
            first_query = false;
            if (!send_ranges(b, report->ranges, true)) return false;
            retry = 0;
            if (!ask()) return false;
            asked_at = Clock::now();
            deadline = asked_at + Milliseconds(timeout_ms);
        }
    }

    bool run() {
        name = fs::path(args.path).filename().string();
        std::error_code ec;
        if (!fs::is_regular_file(args.path, ec) || ec) return fail("input is not a regular file");
        file_size = fs::file_size(args.path, ec);
        if (ec || file_size == 0) return fail("cannot use an empty or unreadable input");
        records = num_records(file_size, rec);
        if (records > UINT32_MAX) return fail("file too large for 32-bit record numbers");
        if (name.empty() || name.size() > 255 || name.find('\\') != std::string::npos) return fail("bad destination basename");
        if (!resolve(args.host.c_str(), args.port, peer)) return fail("cannot resolve host");
        sock = socket(AF_INET, SOCK_DGRAM, 0);
        if (sock < 0) return fail("socket: " + std::string(std::strerror(errno)));
        set_socket_buffers(sock, !args.quiet);
        xid = std::random_device{}();
        if (!setup()) return false;
        if (!args.quiet)
            std::printf("setup OK: xid=%08x file=%s size=%llu records=%llu rec=%u M=%u rec/pkt=%d\n",
                xid, name.c_str(), (unsigned long long)file_size, (unsigned long long)records, rec, m, recs_per_pkt(rec));
        reader = std::make_unique<DiskReader>(args.path, file_size, rec, m);
        if (!reader->open()) return fail("cannot open input file");
        reader->start();
        for (uint64_t first = 1; first <= records; first += m) {
            if (!guard()) return false;
            BlastBuf b;
            if (!reader->next(b, active_deadline())) {
                if (!guard()) return false;
                return fail("disk reader ended before the next blast");
            }
            if (b.first != first || b.last != std::min(first + m - 1, records)) return fail("unexpected disk buffer interval");
            if (!run_blast(b)) return false;
            if (!args.quiet) std::printf("blast [%u,%u] complete\n", b.first, b.last);
            // b stays alive until a matching empty report; its next iteration
            // starts only after the reader has been allowed to reuse this slot.
            if (state == State::DISCONNECT) return true;
        }
        return fail("transfer ended without final confirmation");
    }

    void cleanup() {
        if (state == State::DISCONNECT) {
            auto packet = encode_disconnect(xid);
            auto deadline = Clock::now() + Milliseconds(500);
            for (int i = 0; i < 3; ++i) {
                auto result = send_with_loss_until(sock, peer, packet, garbler, deadline, cancelled);
                if (result != SendResult::SENT && result != SendResult::DROPPED)
                    teardown_warning = "DISCONNECT could not be sent; receiver must finish through linger";
            }
            state = State::DONE;
        }
        reader.reset();
    }
    double elapsed() const {
        return started ? std::chrono::duration<double>(finished_at - started_at).count() : 0;
    }
};

static uint64_t total(const std::array<uint64_t, MSG_TYPES + 1>& counts) {
    uint64_t sum = 0;
    for (int t = 1; t <= MSG_TYPES; ++t) sum += counts[t];
    return sum;
}
static std::string csv_field(const std::string& text) {
    std::string quoted = "\"";
    for (char c : text) { if (c == '"') quoted += '"'; quoted += c; }
    return quoted + '"';
}
static bool append_csv(const std::string& path, const Args& a, const Sender& s, double mbps) {
    const std::string header = "file,size_bytes,rec_size,m,loss,seed,timeout_ms,adaptive,result,elapsed_s,"
        "throughput_mbps,data_pkts_first,data_pkts_retx,recs_retx,repair_rounds,ibo_sent,timeouts,"
        "pkts_attempted,pkts_sent,pkts_dropped,local_send_errors,failure_reason,teardown_warning,"
        "blast_timeout_ms,session_timeout_ms";
    std::ifstream previous(path);
    std::string first_line;
    if (previous && std::getline(previous, first_line) && !first_line.empty() && first_line != header) {
        std::fprintf(stderr, "warning: CSV header differs; use a new results file: %s\n", path.c_str());
        return false;
    }
    std::FILE* file = std::fopen(path.c_str(), "a");
    if (!file) { std::perror("warning: CSV open"); return false; }
    bool ok = !first_line.empty() || std::fprintf(file, "%s\n", header.c_str()) >= 0;
    int count = std::fprintf(file,
        "%s,%llu,%u,%u,%.6f,%u,%d,%d,%s,%.9f,%.6f,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%s,%s,%d,%d\n",
        csv_field(s.name).c_str(), (unsigned long long)s.file_size, s.rec, s.m, a.loss, a.seed, a.timeout_ms,
        a.adaptive ? 1 : 0, s.state == State::DONE ? "ok" : "failed", s.elapsed(), mbps,
        (unsigned long long)s.stats.data_pkts_first, (unsigned long long)s.stats.data_pkts_retx,
        (unsigned long long)s.stats.recs_retx, (unsigned long long)s.stats.repair_rounds,
        (unsigned long long)s.stats.ibo_sent, (unsigned long long)s.stats.timeouts,
        (unsigned long long)total(s.garbler.attempts), (unsigned long long)total(s.garbler.sent),
        (unsigned long long)total(s.garbler.drops), (unsigned long long)total(s.garbler.errors),
        csv_field(s.failure_reason).c_str(), csv_field(s.teardown_warning).c_str(),
        a.blast_timeout_ms, a.session_timeout_ms);
    if (count < 0) ok = false;
    if (std::fclose(file) != 0) ok = false;
    if (!ok) std::fprintf(stderr, "warning: CSV write failed: %s\n", path.c_str());
    return ok;
}

int main(int argc, char** argv) {
    if (argc == 2 && std::string(argv[1]) == "--help") { usage(argv[0]); return 0; }
    Args args;
    if (!parse_args(argc, argv, args)) { usage(argv[0]); return 2; }
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    Garbler garbler(args.loss, args.seed);
    Sender sender(args, garbler);
    try { sender.run(); }
    catch (const std::exception& e) { sender.fail(e.what()); }
    sender.cleanup();
    double elapsed = sender.elapsed();
    double mbps = sender.state == State::DONE && elapsed > 0 ? double(sender.file_size) * 8 / elapsed / 1e6 : 0;
    if (sender.state == State::DONE)
        std::printf("BLAST sender: DONE %s %llu bytes in %.3f s = %.2f Mbps (rec=%u M=%u loss=%.2f)\n",
            sender.name.c_str(), (unsigned long long)sender.file_size, elapsed, mbps, sender.rec, sender.m, args.loss);
    else std::printf("BLAST sender: FAILED (%s) after %.3f s\n", sender.failure_reason.c_str(), elapsed);
    std::printf("blasts=%llu repair_rounds=%llu data_pkts=%llu+%llu retx records_retx=%llu timeouts=%llu "
        "attempts=%llu sent=%llu dropped=%llu local_errors=%llu\n",
        (unsigned long long)sender.stats.blasts, (unsigned long long)sender.stats.repair_rounds,
        (unsigned long long)sender.stats.data_pkts_first, (unsigned long long)sender.stats.data_pkts_retx,
        (unsigned long long)sender.stats.recs_retx, (unsigned long long)sender.stats.timeouts,
        (unsigned long long)total(garbler.attempts), (unsigned long long)total(garbler.sent),
        (unsigned long long)total(garbler.drops), (unsigned long long)total(garbler.errors));
    if (!args.quiet)
        for (int t = 1; t <= MSG_TYPES; ++t)
            if (garbler.attempts[t])
                std::printf("  %-14s attempts=%llu sent=%llu drops=%llu errors=%llu\n", type_name(t),
                    (unsigned long long)garbler.attempts[t], (unsigned long long)garbler.sent[t],
                    (unsigned long long)garbler.drops[t], (unsigned long long)garbler.errors[t]);
    if (!sender.teardown_warning.empty()) std::fprintf(stderr, "warning: %s\n", sender.teardown_warning.c_str());
    if (!args.csv.empty()) append_csv(args.csv, args, sender, mbps);
    return sender.state == State::DONE ? 0 : 1;
}
