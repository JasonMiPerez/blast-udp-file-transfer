#define main receiver_program_main
#include "../src/receiver/receiver.cpp"
#undef main

#include <fcntl.h>
#include <iostream>

static int checks = 0;
static void check(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
    ++checks;
}

struct TempDirectory {
    fs::path path;
    TempDirectory() {
        std::string pattern = (fs::temp_directory_path() / "blast-receiver-unit-XXXXXX").string();
        char* result = mkdtemp(pattern.data());
        if (!result) throw std::runtime_error("cannot create test directory");
        path = result;
    }
    ~TempDirectory() { std::error_code ec; fs::remove_all(path, ec); }
};

static DiskWriter::Status wait_for_writer(DiskWriter& writer) {
    auto deadline = Clock::now() + Milliseconds(2000);
    for (;;) {
        auto status = writer.status();
        if (status.closed || !status.error.empty()) return status;
        if (Clock::now() >= deadline) throw std::runtime_error("writer did not finish within deadline");
        std::this_thread::yield();
    }
}

static void test_fifo_and_two_slots(const fs::path& path) {
    int fd = open(path.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
    check(fd >= 0, "output did not open");
    {
        DiskWriter writer(fd);
        int first = writer.acquire(3), second = writer.acquire(4);
        check(first >= 0 && second >= 0 && first != second, "writer did not reserve two distinct slots");
        check(writer.acquire(1) == -1, "writer exposed a third payload buffer");
        writer.bytes(first) = {'a','b','c'};
        writer.bytes(second) = {'d','e','f','g'};
        writer.enqueue(first, false);
        bool rejected_duplicate = false;
        try { writer.enqueue(first, false); }
        catch (const std::logic_error&) { rejected_duplicate = true; }
        check(rejected_duplicate, "writer accepted the same buffer twice");
        writer.enqueue(second, true);
        writer.start();
        auto status = wait_for_writer(writer);
        check(status.error.empty(), "valid FIFO writes failed");
        check(status.closed && status.written == 7, "writer signalled completion before all bytes/close");
        for (int i = 0; i < 3; ++i) {
            auto again = writer.status();
            check(again.closed && again.written == 7 && again.error.empty(), "completion was not persistent");
        }
    }
    std::ifstream input(path, std::ios::binary);
    std::string bytes((std::istreambuf_iterator<char>(input)), {});
    check(bytes == "abcdefg", "writer changed byte contents or FIFO order");
}

static void test_write_error(const fs::path& path) {
    int fd = open(path.c_str(), O_RDONLY);
    check(fd >= 0, "read-only test descriptor did not open");
    DiskWriter writer(fd);
    int slot = writer.acquire(1);
    writer.bytes(slot)[0] = 'x';
    writer.enqueue(slot, true);
    writer.start();
    auto status = wait_for_writer(writer);
    check(status.error.find("output write") != std::string::npos, "real write error was not published");
    check(!status.closed && status.written == 0, "write failure became successful completion");
    check(writer.status().error == status.error, "worker error was not persistent");
}

static void test_stop_wakes_idle_writer(const fs::path& path) {
    int fd = open(path.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
    check(fd >= 0, "stop-test output did not open");
    DiskWriter writer(fd);
    writer.start();
    auto before = Clock::now();
    writer.stop();
    check(Clock::now() - before < Milliseconds(1000), "stop did not wake the idle writer");
    auto status = writer.status();
    check(!status.closed && status.written == 0 && status.error.empty(), "stopping an idle writer reported completion");
    writer.stop(); // Repeated cleanup must remain safe.
}

static void test_partial_write_accounting() {
    // A nonblocking pipe fills partway through this buffer, then returns EAGAIN.
    // This exercises an I/O failure after bytes have already been accepted.
    int fds[2];
    check(pipe(fds) == 0, "partial-write pipe did not open");
    check(fcntl(fds[1], F_SETFL, O_NONBLOCK) == 0, "pipe could not be made nonblocking");
    DiskWriter writer(fds[1]);
    int slot = writer.acquire(1024 * 1024);
    writer.enqueue(slot, true);
    writer.start();
    auto status = wait_for_writer(writer);
    check(!status.error.empty() && !status.closed, "partial-write error became completion");
    check(status.written > 0 && status.written < 1024 * 1024, "partial-write count was lost");
    writer.stop();
    uint64_t actual = 0;
    char bytes[4096];
    for (ssize_t n; (n = read(fds[0], bytes, sizeof(bytes))) > 0;) actual += uint64_t(n);
    close(fds[0]);
    check(actual == status.written, "reported bytes differ from accepted partial writes");
}

int main() {
    try {
        TempDirectory temporary;
        auto path = temporary.path / "output.bin";
        test_fifo_and_two_slots(path);
        test_write_error(path);
        test_stop_wakes_idle_writer(temporary.path / "stopped.bin");
        test_partial_write_accounting();
        std::cout << "receiver unit checks: " << checks << " passed\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "receiver unit check failed: " << e.what() << '\n';
        return 1;
    }
}
