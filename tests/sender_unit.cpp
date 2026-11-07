#define main sender_program_main
#include "../src/sender/sender.cpp"
#undef main

#include <iostream>
#include <limits>

static int checks = 0;
static void check(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
    ++checks;
}

struct TempDirectory {
    fs::path path;
    TempDirectory() {
        std::string pattern = (fs::temp_directory_path() / "blast-sender-unit-XXXXXX").string();
        char* result = mkdtemp(pattern.data());
        if (!result) throw std::runtime_error("cannot create test directory");
        path = result;
    }
    ~TempDirectory() { std::error_code ec; fs::remove_all(path, ec); }
};

static void test_record_boundaries() {
    for (uint16_t rec : {256, 512, 1024}) {
        check(num_records(UINT64_MAX, rec) == UINT64_MAX / rec + 1,
              "record count overflowed at UINT64_MAX");
        Args args;
        args.rec = rec;
        Garbler loss(1.0, 1);
        Sender sender(args, loss);
        sender.file_size = uint64_t(UINT32_MAX) * rec;
        sender.records = UINT32_MAX;
        sender.session_deadline = Clock::now() + Milliseconds(1000);
        sender.blast_deadline = sender.session_deadline;
        sender.blast_active = true;
        BlastBuf last{UINT32_MAX, UINT32_MAX, std::vector<uint8_t>(rec, 0xa5)};
        check(sender.send_ranges(last, {{UINT32_MAX, UINT32_MAX}}, false),
              "could not send final 32-bit record");
        check(sender.send_ranges(last, {{UINT32_MAX, UINT32_MAX}}, true),
              "could not repair final 32-bit record");
        check(sender.stats.data_pkts_first == 1 && sender.stats.data_pkts_retx == 1 &&
              sender.stats.recs_retx == 1 && loss.drops[3] == 2,
              "final-record packet counts differ");
    }
    for (Range interval : {Range{0, 0}, Range{2, 1}}) {
        auto packet = encode_rec_miss({7, interval.st, interval.end, {}});
        check(!decode_rec_miss(packet.data(), packet.size()), "accepted invalid empty report");
    }
    auto packet = encode_rec_miss({7, 1, 1, {}});
    check(bool(decode_rec_miss(packet.data(), packet.size())), "rejected valid empty report");
}

static void test_send_outcomes() {
    sockaddr_in peer{};
    auto packet = encode_disconnect(7);
    auto deadline = Clock::now() + Milliseconds(1000);
    Garbler kept(0.0, 1), dropped(1.0, 1), untouched(0.0, 1);
    check(send_with_loss_until(-1, peer, packet, kept, deadline) == SendResult::ERROR,
          "invalid socket was not a local error");
    check(kept.attempts[6] == 1 && kept.errors[6] == 1 && kept.drops[6] == 0 && kept.sent[6] == 0,
          "local error counters differ");
    check(send_with_loss_until(-1, peer, packet, dropped, deadline) == SendResult::DROPPED,
          "injected loss incorrectly used the socket");
    check(dropped.attempts[6] == 1 && dropped.drops[6] == 1 && dropped.errors[6] == 0,
          "injected loss counters differ");
    check(send_with_loss_until(-1, peer, packet, untouched, Clock::now() - Milliseconds(1)) ==
          SendResult::TIMED_OUT, "expired send deadline was ignored");
    stop_requested = 1;
    auto result = send_with_loss_until(-1, peer, packet, untouched, deadline, cancelled);
    stop_requested = 0;
    check(result == SendResult::CANCELLED, "send cancellation was ignored");
    check(total(untouched.attempts) == 0, "aborted send drew a loss decision");
}

static void test_reader(const fs::path& input) {
    BlastBuf buffer;
    {
        DiskReader reader(input.string(), 3, 256, 200);
        check(reader.open(), "temporary input did not open");
        auto before = Clock::now();
        check(!reader.next(buffer, before + Milliseconds(10)), "unstarted reader ignored deadline");
        check(Clock::now() - before < Milliseconds(1000), "reader deadline took too long");
        check(reader.error().empty(), "reader timeout became a disk error");
        stop_requested = 1;
        bool ready = reader.next(buffer, Clock::now() + Milliseconds(1000));
        stop_requested = 0;
        check(!ready, "reader ignored cancellation");
        reader.stop();
        check(!reader.next(buffer, Clock::now() + Milliseconds(1000)), "stopped reader kept waiting");
    }
    {
        DiskReader reader(input.string(), 4, 256, 200); // Actual file is only three bytes.
        reader.start();
        check(!reader.next(buffer, Clock::now() + Milliseconds(1000)), "short input was accepted");
        check(reader.error().find("disk read error") != std::string::npos,
              "worker read failure was not propagated");
    }
    {
        DiskReader reader(input.string(), 3, 256, 200);
        reader.start();
        check(reader.next(buffer, Clock::now() + Milliseconds(1000)), "valid short final record failed");
        check(buffer.first == 1 && buffer.last == 1 && buffer.data == std::vector<uint8_t>({'a','b','c'}),
              "reader changed final-record bytes or bounds");
        check(!reader.next(buffer, Clock::now() + Milliseconds(1000)) && reader.error().empty(),
              "reader did not publish normal completion");
    }
}

int main() {
    try {
        TempDirectory temporary;
        auto input = temporary.path / "input.bin";
        { std::ofstream out(input, std::ios::binary); out << "abc"; }
        test_record_boundaries();
        test_send_outcomes();
        test_reader(input);
        std::cout << "sender unit checks: " << checks << " passed\n";
        return 0;
    } catch (const std::exception& e) {
        stop_requested = 0;
        std::cerr << "sender unit check failed: " << e.what() << '\n';
        return 1;
    }
}
