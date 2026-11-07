// BLAST receiver: validated records, two disk buffers, repair replies, and linger.
#include "blast/net.h"
#include <arpa/inet.h>
#include <atomic>
#include <condition_variable>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>

using namespace blast;
namespace fs = std::filesystem;
using Milliseconds = std::chrono::milliseconds;

static volatile std::sig_atomic_t stop_requested = 0;
static void on_signal(int) { stop_requested = 1; }
static bool cancelled() { return stop_requested != 0; }

enum class State { PREPARE, LISTEN, RECEIVE, HANDOFF, FINALIZE, LINGER, DONE, FAILED };
struct Args {
    std::string directory, bind_address = "0.0.0.0", csv;
    uint16_t port = 50000, m = M_DEFAULT;
    uint32_t seed = 2;
    double loss = 0;
    int listen_ms = 30000, blast_ms = 60000, session_ms = 300000, linger_ms = 20000;
    bool quiet = false;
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
    if (argc < 3) return false;
    long value;
    if (!parse_int(argv[1], 0, 65535, value)) return false;
    a.port = uint16_t(value);
    a.directory = argv[2];
    if (a.directory.empty()) return false;
    for (int i = 3; i < argc; ++i) {
        std::string key = argv[i];
        if (key == "--quiet") { a.quiet = true; continue; }
        if (++i == argc) return false;
        const char* text = argv[i];
        if (key == "--bind") a.bind_address = text;
        else if (key == "--csv") a.csv = text;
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
        } else if (key == "--listen-timeout" || key == "--blast-timeout" ||
                   key == "--session-timeout" || key == "--linger") {
            if (!parse_int(text, 1, 3600000, value)) return false;
            if (key == "--listen-timeout") a.listen_ms = int(value);
            else if (key == "--blast-timeout") a.blast_ms = int(value);
            else if (key == "--session-timeout") a.session_ms = int(value);
            else a.linger_ms = int(value);
        } else return false;
    }
    in_addr address{};
    return inet_pton(AF_INET, a.bind_address.c_str(), &address) == 1;
}
static void usage(const char* program) {
    std::printf("usage: %s <port> <output-directory> [options]\n"
        "  --bind IPv4          listening address (default 0.0.0.0)\n"
        "  --m 200..10000       maximum accepted records per blast (default 1000)\n"
        "  --loss p             outgoing drop probability, 0 <= p < 1\n"
        "  --seed n             garbler seed (default 2)\n"
        "  --listen-timeout ms  initial header wait (default 30000)\n"
        "  --blast-timeout ms   absolute current-blast limit (default 60000)\n"
        "  --session-timeout ms absolute transfer limit (default 300000)\n"
        "  --linger ms          final-response replay period (default 20000)\n"
        "  --csv path           append one result row\n"
        "  --quiet              suppress transfer progress\n", program);
}

class DiskWriter {
    enum class Ownership { FREE, RECEIVING, QUEUED, WRITING };
    struct Slot { Ownership owner = Ownership::FREE; std::vector<uint8_t> bytes; };
    std::array<Slot, 2> slots_;
    std::deque<int> queue_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::atomic<bool> stopping_{false};
    bool finishing_ = false, closed_ = false;
    uint64_t written_ = 0;
    std::string error_;
    int fd_;
    std::thread worker_;

    void close_file() {
        int fd = fd_;
        fd_ = -1;
        if (fd >= 0 && close(fd) != 0) throw std::runtime_error("output close: " + std::string(std::strerror(errno)));
    }
    void run() {
        try {
            for (;;) {
                int index;
                {
                    std::unique_lock<std::mutex> lock(mutex_);
                    changed_.wait(lock, [&] { return stopping_ || !queue_.empty() || finishing_; });
                    if (stopping_) break;
                    if (queue_.empty()) {
                        lock.unlock();
                        close_file();
                        lock.lock();
                        closed_ = true;
                        changed_.notify_all();
                        return;
                    }
                    index = queue_.front();
                    queue_.pop_front();
                    slots_[index].owner = Ownership::WRITING;
                }
                const auto& bytes = slots_[index].bytes;
                size_t offset = 0;
                while (offset < bytes.size()) {
                    if (stopping_) break;
                    ssize_t n = write(fd_, bytes.data() + offset, bytes.size() - offset);
                    if (n < 0 && errno == EINTR) continue;
                    if (n <= 0) throw std::runtime_error("output write: " + std::string(n < 0 ? std::strerror(errno) : "zero-byte write"));
                    offset += size_t(n);
                    std::lock_guard<std::mutex> lock(mutex_);
                    written_ += uint64_t(n);
                }
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    if (!stopping_) slots_[index].owner = Ownership::FREE;
                    changed_.notify_all();
                }
                if (stopping_) break;
            }
            close_file();
        } catch (const std::exception& e) {
            std::lock_guard<std::mutex> lock(mutex_);
            error_ = e.what();
            changed_.notify_all();
        }
    }
public:
    struct Status { std::string error; bool closed; uint64_t written; };
    explicit DiskWriter(int fd) : fd_(fd) {}
    void start() { worker_ = std::thread([this] { run(); }); }
    int acquire(size_t bytes) {
        std::lock_guard<std::mutex> lock(mutex_);
        for (int i = 0; i < 2; ++i) {
            if (slots_[i].owner == Ownership::FREE) {
                slots_[i].bytes.resize(bytes);
                slots_[i].owner = Ownership::RECEIVING;
                return i;
            }
        }
        return -1;
    }
    // The network owns a RECEIVING slot exclusively until enqueue().
    std::vector<uint8_t>& bytes(int index) { return slots_[index].bytes; }
    void enqueue(int index, bool final) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (slots_[index].owner != Ownership::RECEIVING) throw std::logic_error("buffer queued twice");
        queue_.push_back(index);
        slots_[index].owner = Ownership::QUEUED;
        if (final) finishing_ = true;
        changed_.notify_all();
    }
    Status status() {
        std::lock_guard<std::mutex> lock(mutex_);
        return {error_, closed_, written_};
    }
    void stop() {
        { std::lock_guard<std::mutex> lock(mutex_); stopping_ = true; }
        changed_.notify_all();
        if (worker_.joinable()) worker_.join();
        if (fd_ >= 0) { close(fd_); fd_ = -1; }
    }
    ~DiskWriter() { stop(); }
};

struct Receiver {
    const Args& args;
    Garbler& garbler;
    State state = State::PREPARE;
    int sock = -1, active_slot = -1;
    sockaddr_in peer{};
    std::optional<FileHdr> header;
    uint16_t m = 0;
    uint64_t records = 0, completed = 0;
    uint32_t lo = 0, hi = 0, pending_lo = 0, pending_hi = 0;
    std::vector<uint8_t> present;
    size_t received = 0;
    std::unique_ptr<DiskWriter> writer;
    fs::path temporary_path, output_path;
    std::string failure_reason, teardown_warning;
    bool complete = false, sender_confirmed = false, blast_armed = false;
    Clock::time_point started_at = Clock::now(), finished_at{};
    Clock::time_point listen_deadline{}, session_deadline{}, blast_deadline{}, linger_deadline{};
    uint64_t packets_received = 0, invalid_packets = 0, unique_records = 0, duplicate_records = 0, blasts = 0, bytes_written = 0;

    Receiver(const Args& a, Garbler& g) : args(a), garbler(g) {}
    ~Receiver() { writer.reset(); if (sock >= 0) close(sock); }
    bool fail(const std::string& reason) {
        if (complete) { teardown_warning = reason; state = State::DONE; }
        else if (state != State::FAILED) {
            failure_reason = reason;
            finished_at = Clock::now();
            state = State::FAILED;
        }
        return false;
    }
    Clock::time_point deadline() const {
        if (state == State::LISTEN) return listen_deadline;
        if (state == State::LINGER) return linger_deadline;
        return blast_armed ? std::min(session_deadline, blast_deadline) : session_deadline;
    }
    bool guard() {
        if (state == State::DONE || state == State::FAILED) return false;
        if (cancelled()) return fail("cancelled");
        if (writer) {
            auto status = writer->status();
            bytes_written = status.written;
            if (!status.error.empty()) return fail(status.error);
        }
        auto now = Clock::now();
        if (state == State::LINGER) {
            if (now >= linger_deadline) { state = State::DONE; return false; }
        } else if (state == State::LISTEN) {
            if (now >= listen_deadline) return fail("initial listen deadline");
        } else {
            if (now >= session_deadline) return fail("session deadline");
            if (blast_armed && now >= blast_deadline) return fail("blast deadline");
        }
        return true;
    }
    bool send_reply(const std::vector<uint8_t>& packet) {
        if (!guard()) return false;
        auto result = send_with_loss_until(sock, peer, packet, garbler, deadline(), cancelled);
        if (result == SendResult::SENT || result == SendResult::DROPPED) return true;
        if (result == SendResult::ERROR) return fail("sendto: " + std::string(std::strerror(errno)));
        if (!guard()) return false;
        return fail("reply send deadline");
    }
    bool send_empty(uint32_t first, uint32_t last) {
        return send_reply(encode_rec_miss({header->xid, first, last, {}}));
    }
    void arm_blast() {
        if (!blast_armed) {
            blast_armed = true;
            blast_deadline = Clock::now() + Milliseconds(args.blast_ms);
        }
    }
    uint32_t interval_end(uint64_t first) const {
        return uint32_t(std::min(first + m - 1, records));
    }
    size_t interval_bytes(uint32_t first, uint32_t last) const {
        uint64_t start = record_offset(first, header->rec_size);
        uint64_t end = record_offset(last, header->rec_size) + record_len(last, header->file_size, header->rec_size);
        return size_t(end - start);
    }
    void initialize_blast(uint32_t first, int slot) {
        lo = first; hi = interval_end(first); active_slot = slot;
        present.assign(size_t(hi - lo) + 1, 0);
        received = 0;
    }
    static bool valid_header(const FileHdr& h) {
        if (!h.file_size || !valid_rec_size(h.rec_size) || h.m < M_MIN || h.m > M_MAX) return false;
        if (num_records(h.file_size, h.rec_size) > UINT32_MAX) return false;
        if (h.name.empty() || h.name.size() > 255 || h.name == "." || h.name == "..") return false;
        return h.name.find('/') == std::string::npos && h.name.find('\\') == std::string::npos && h.name.find('\0') == std::string::npos;
    }
    bool same_header(const FileHdr& h) const {
        return h.xid == header->xid && h.file_size == header->file_size && h.rec_size == header->rec_size &&
               h.m == header->m && h.name == header->name;
    }
    bool accept_header(const FileHdr& h, const sockaddr_in& from) {
        header = h; peer = from; m = std::min(h.m, args.m);
        records = num_records(h.file_size, h.rec_size);
        started_at = Clock::now();
        session_deadline = started_at + Milliseconds(args.session_ms);
        output_path = fs::path(args.directory) / h.name;
        std::error_code ec;
        auto status = fs::symlink_status(output_path, ec);
        if (ec && ec != std::errc::no_such_file_or_directory) return fail("cannot check destination: " + ec.message());
        if (fs::exists(status)) return fail("destination already exists: " + output_path.string());
        std::string pattern = (fs::path(args.directory) / (".blast-" + std::to_string(h.xid) + "-XXXXXX.part")).string();
        int fd = mkstemps(pattern.data(), 5);
        if (fd < 0) return fail("create temporary output: " + std::string(std::strerror(errno)));
        temporary_path = pattern;
        try { writer = std::make_unique<DiskWriter>(fd); }
        catch (...) { close(fd); throw; }
        int slot = writer->acquire(interval_bytes(1, interval_end(1)));
        initialize_blast(1, slot);
        writer->start();
        state = State::RECEIVE;
        if (!args.quiet) std::printf("accepted %s: bytes=%llu rec=%u M=%u\n", h.name.c_str(), (unsigned long long)h.file_size, h.rec_size, m);
        return send_reply(encode_file_hdr_ack({h.xid, h.rec_size, m}));
    }
    void data_packet(const uint8_t* packet, size_t length) {
        if (state != State::RECEIVE) return;
        auto data = decode_data(packet, length);
        if (!data || data->xid != header->xid || records_in(data->segs) > uint32_t(recs_per_pkt(header->rec_size))) {
            ++invalid_packets; return;
        }
        size_t expected = 0;
        for (const auto& range : data->segs) {
            if (range.st < lo || range.end > hi) { ++invalid_packets; return; }
            for (uint64_t r = range.st; r <= range.end; ++r) expected += record_len(uint32_t(r), header->file_size, header->rec_size);
        }
        if (expected != data->payload_len) { ++invalid_packets; return; }
        arm_blast();
        auto& bytes = writer->bytes(active_slot);
        size_t payload_offset = 0;
        for (const auto& range : data->segs) {
            for (uint64_t r = range.st; r <= range.end; ++r) {
                size_t size = record_len(uint32_t(r), header->file_size, header->rec_size);
                size_t index = size_t(r - lo);
                if (!present[index]) {
                    std::memcpy(bytes.data() + index * header->rec_size, data->payload + payload_offset, size);
                    present[index] = 1; ++received; ++unique_records;
                } else ++duplicate_records;
                payload_offset += size;
            }
        }
    }
    bool completed_interval(const IsBlastOver& query) const {
        return (uint64_t(query.first) - 1) % m == 0 && query.last == interval_end(query.first) && query.last <= completed;
    }
    void query_packet(const uint8_t* packet, size_t length) {
        auto query = decode_is_blast_over(packet, length);
        if (!query || query->xid != header->xid) { ++invalid_packets; return; }
        if (completed_interval(*query)) { send_empty(query->first, query->last); return; }
        if (query->first != lo || query->last != hi) { ++invalid_packets; return; }
        if (state != State::RECEIVE) return; // HANDOFF/FINALIZE already queued this interval.
        arm_blast();
        std::vector<Range> missing;
        for (size_t i = 0; i < present.size();) {
            if (present[i]) { ++i; continue; }
            size_t first = i;
            while (i < present.size() && !present[i]) ++i;
            if (missing.size() < MAX_MISS_RANGES) missing.push_back({uint32_t(uint64_t(lo) + first), uint32_t(uint64_t(lo) + i - 1)});
        }
        if (!missing.empty()) {
            send_reply(encode_rec_miss({header->xid, lo, hi, missing}));
            return;
        }
        pending_lo = lo; pending_hi = hi;
        bool final = hi == records;
        writer->enqueue(active_slot, final);
        active_slot = -1;
        state = final ? State::FINALIZE : State::HANDOFF;
    }
    void apply_worker() {
        if (state == State::HANDOFF) {
            uint32_t next = uint32_t(uint64_t(pending_hi) + 1);
            int slot = writer->acquire(interval_bytes(next, interval_end(next)));
            if (slot < 0) return;
            completed = pending_hi;
            ++blasts;
            initialize_blast(next, slot);
            blast_armed = false;
            state = State::RECEIVE;
            send_empty(pending_lo, pending_hi);
        } else if (state == State::FINALIZE) {
            auto status = writer->status();
            if (!status.closed) return;
            if (!status.error.empty()) { fail(status.error); return; }
            if (status.written != header->file_size) { fail("output byte count differs from header"); return; }
            if (!guard()) return;
            // link() publishes the closed file atomically without replacing a
            // destination another process may have created after setup.
            if (link(temporary_path.c_str(), output_path.c_str()) != 0) {
                fail("publish output: " + std::string(std::strerror(errno))); return;
            }
            complete = true;
            finished_at = Clock::now();
            completed = records;
            ++blasts;
            bytes_written = status.written;
            if (unlink(temporary_path.c_str()) != 0) teardown_warning = "completed output published; could not remove temporary hard link";
            blast_armed = false;
            state = State::LINGER;
            linger_deadline = Clock::now() + Milliseconds(args.linger_ms);
            if (!args.quiet) std::printf("file complete: %s; waiting for disconnect\n", output_path.c_str());
            send_empty(pending_lo, pending_hi);
        }
    }
    void packet(const uint8_t* bytes, size_t length, const sockaddr_in& from) {
        ++packets_received;
        auto type = peek_type(bytes, length);
        if (!type) { ++invalid_packets; return; }
        if (state == State::LISTEN) {
            auto h = decode_file_hdr(bytes, length);
            if (!h || !valid_header(*h)) { ++invalid_packets; return; }
            accept_header(*h, from);
            return;
        }
        if (!same_peer(from, peer)) { ++invalid_packets; return; }
        if (*type == MsgType::FILE_HDR) {
            auto h = decode_file_hdr(bytes, length);
            if (h && same_header(*h)) send_reply(encode_file_hdr_ack({header->xid, header->rec_size, m}));
            else ++invalid_packets;
        } else if (*type == MsgType::DATA) data_packet(bytes, length);
        else if (*type == MsgType::IS_BLAST_OVER) query_packet(bytes, length);
        else if (*type == MsgType::DISCONNECT && state == State::LINGER) {
            auto id = decode_disconnect(bytes, length);
            if (id && *id == header->xid) { sender_confirmed = true; state = State::DONE; }
            else ++invalid_packets;
        } else ++invalid_packets;
    }
    bool run() {
        std::error_code ec;
        fs::create_directories(args.directory, ec);
        if (ec || !fs::is_directory(args.directory)) return fail("cannot use output directory");
        sock = socket(AF_INET, SOCK_DGRAM, 0);
        if (sock < 0) return fail("socket: " + std::string(std::strerror(errno)));
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(args.port);
        inet_pton(AF_INET, args.bind_address.c_str(), &address.sin_addr);
        if (bind(sock, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) return fail("bind: " + std::string(std::strerror(errno)));
        socklen_t address_size = sizeof(address);
        if (getsockname(sock, reinterpret_cast<sockaddr*>(&address), &address_size) != 0) return fail("getsockname failed");
        set_socket_buffers(sock, !args.quiet);
        state = State::LISTEN;
        started_at = Clock::now();
        listen_deadline = started_at + Milliseconds(args.listen_ms);
        std::printf("receiver listening on %u\n", ntohs(address.sin_port));
        std::fflush(stdout);
        uint8_t bytes[MAX_DGRAM];
        while (guard()) {
            apply_worker();
            if (!guard()) break;
            pollfd pfd{sock, POLLIN, 0};
            int rc = poll(&pfd, 1, std::min(ms_left(deadline()), 10));
            if (rc < 0) {
                if (errno == EINTR) continue;
                return fail("poll: " + std::string(std::strerror(errno)));
            }
            if (!guard()) break;
            apply_worker();
            if (!guard()) break;
            if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) return fail("socket poll error");
            if (!(pfd.revents & POLLIN)) continue;
            sockaddr_in from{};
            iovec data{bytes, sizeof(bytes)};
            msghdr message{};
            message.msg_name = &from; message.msg_namelen = sizeof(from);
            message.msg_iov = &data; message.msg_iovlen = 1;
            ssize_t n = recvmsg(sock, &message, MSG_DONTWAIT);
            if (n < 0) {
                if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
                return fail("recvmsg: " + std::string(std::strerror(errno)));
            }
            if (!guard()) break;
            if (message.msg_flags & MSG_TRUNC || n > ssize_t(UDP_PAYLOAD_MAX)) { ++invalid_packets; continue; }
            packet(bytes, size_t(n), from);
        }
        return complete;
    }
    void cleanup() {
        if (writer) {
            writer->stop();
            bytes_written = writer->status().written;
            writer.reset();
        }
    }
    double elapsed() const { return std::chrono::duration<double>(finished_at - started_at).count(); }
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
static bool append_csv(const std::string& path, const Receiver& r) {
    const std::string header = "file,size_bytes,rec_size,m,loss,seed,result,sender_confirmed,elapsed_s,bytes_written,"
        "blasts,unique_records,duplicate_records,packets_received,invalid_packets,pkts_attempted,pkts_sent,pkts_dropped,"
        "local_send_errors,failure_reason,teardown_warning";
    std::ifstream previous(path);
    std::string first_line;
    if (previous && std::getline(previous, first_line) && !first_line.empty() && first_line != header) {
        std::fprintf(stderr, "warning: CSV header differs; use a new results file: %s\n", path.c_str());
        return false;
    }
    std::FILE* file = std::fopen(path.c_str(), "a");
    if (!file) { std::perror("warning: CSV open"); return false; }
    bool ok = !first_line.empty() || std::fprintf(file, "%s\n", header.c_str()) >= 0;
    const auto& h = r.header;
    int count = std::fprintf(file, "%s,%llu,%u,%u,%.6f,%u,%s,%d,%.9f,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%s,%s\n",
        csv_field(h ? h->name : "").c_str(), (unsigned long long)(h ? h->file_size : 0), h ? h->rec_size : 0, r.m,
        r.args.loss, r.args.seed, r.complete ? "ok" : "failed", r.sender_confirmed ? 1 : 0, r.elapsed(),
        (unsigned long long)r.bytes_written, (unsigned long long)r.blasts, (unsigned long long)r.unique_records,
        (unsigned long long)r.duplicate_records, (unsigned long long)r.packets_received, (unsigned long long)r.invalid_packets,
        (unsigned long long)total(r.garbler.attempts), (unsigned long long)total(r.garbler.sent),
        (unsigned long long)total(r.garbler.drops), (unsigned long long)total(r.garbler.errors),
        csv_field(r.failure_reason).c_str(), csv_field(r.teardown_warning).c_str());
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
    Receiver receiver(args, garbler);
    try { receiver.run(); }
    catch (const std::exception& e) { receiver.fail(e.what()); }
    receiver.cleanup();
    if (receiver.complete)
        std::printf("BLAST receiver: DONE %s %llu bytes in %.3f s (sender_confirmed=%d)\n", receiver.output_path.c_str(),
            (unsigned long long)receiver.bytes_written, receiver.elapsed(), receiver.sender_confirmed ? 1 : 0);
    else std::printf("BLAST receiver: FAILED (%s) after %.3f s\n", receiver.failure_reason.c_str(), receiver.elapsed());
    std::printf("blasts=%llu unique_records=%llu duplicates=%llu attempts=%llu sent=%llu dropped=%llu\n",
        (unsigned long long)receiver.blasts, (unsigned long long)receiver.unique_records, (unsigned long long)receiver.duplicate_records,
        (unsigned long long)total(garbler.attempts), (unsigned long long)total(garbler.sent), (unsigned long long)total(garbler.drops));
    if (!receiver.complete && !receiver.temporary_path.empty())
        std::fprintf(stderr, "incomplete output retained: %s\n", receiver.temporary_path.c_str());
    if (!receiver.teardown_warning.empty()) std::fprintf(stderr, "warning: %s\n", receiver.teardown_warning.c_str());
    if (!args.csv.empty()) append_csv(args.csv, receiver);
    return receiver.complete ? 0 : 1;
}
