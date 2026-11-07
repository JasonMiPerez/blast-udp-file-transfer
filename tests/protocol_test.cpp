// protocol_test.cpp -- round-trip and size checks for protocol.h
#include "blast/protocol.h"
#include <cassert>
#include <cstdio>
#include <cstring>

using namespace blast;

int main() {
    // FILE_HDR: 19 + L bytes
    auto h = encode_file_hdr({0xDEADBEEF, 10485760, REC_SIZE, 1000, "test10M.bin"});
    assert(h.size() == 19 + 11);
    auto hd = decode_file_hdr(h.data(), h.size());
    assert(hd && hd->xid == 0xDEADBEEF && hd->file_size == 10485760 && hd->m == 1000 && hd->name == "test10M.bin");
    assert(!decode_file_hdr(h.data(), h.size() - 1));          // truncated -> rejected

    // FILE_HDR_ACK: 9 bytes
    auto a = encode_file_hdr_ack({7, REC_SIZE, 500});
    assert(a.size() == 9);
    auto ad = decode_file_hdr_ack(a.data(), a.size());
    assert(ad && ad->xid == 7 && ad->m == 500);

    // IS_BLAST_OVER: 13 bytes
    auto q = encode_is_blast_over({7, 1001, 2000});
    assert(q.size() == 13);
    assert(decode_is_blast_over(q.data(), q.size())->last == 2000);

    // REC_MISS: 15 empty, 15 + 8K otherwise
    auto r0 = encode_rec_miss({7, 1, 1000, {}});
    assert(r0.size() == 15 && decode_rec_miss(r0.data(), r0.size())->ranges.empty());
    auto r2 = encode_rec_miss({7, 1, 1000, {{5, 6}, {8, 10}}});
    assert(r2.size() == 15 + 16);
    assert(decode_rec_miss(r2.data(), r2.size())->ranges.size() == 2);
    auto bad = encode_rec_miss({7, 1, 1000, {{8, 10}, {5, 6}}});   // unsorted -> rejected
    assert(!decode_rec_miss(bad.data(), bad.size()));

    // DATA: proposal example (4,5),(9,9),(12,13) = 5 records in 3 segments
    uint8_t payload[5 * REC_SIZE];
    std::memset(payload, 0xAB, sizeof(payload));
    std::vector<Range> segs{{4, 5}, {9, 9}, {12, 13}};
    auto d = encode_data(7, segs, payload, sizeof(payload));
    assert(d.size() == 7 + 8 * 3 + 5 * REC_SIZE);
    auto dv = decode_data(d.data(), d.size());
    assert(dv && dv->segs.size() == 3 && dv->payload_len == 5 * REC_SIZE);
    std::vector<Range> six{{1, 6}};                                 // 6 records -> rejected
    auto d6 = encode_data(7, six, payload, 0);
    assert(!decode_data(d6.data(), d6.size()));

    // Record helpers: 10 MiB -> 40,960 records; 257-byte file -> short final record
    assert(num_records(10485760) == 40960);
    assert(num_records(257) == 2 && record_len(2, 257) == 1);

    // Other record sizes: 10 MiB at 1024 B -> 10,240 records; short final record
    assert(num_records(10485760, 1024) == 10240);
    assert(num_records(1500, 512) == 3 && record_len(3, 1500, 512) == 476);
    assert(valid_rec_size(512) && !valid_rec_size(300));

    // Records per packet keep the datagram within one 1500-byte frame
    assert(recs_per_pkt(256) == 5 && recs_per_pkt(512) == 2 && recs_per_pkt(1024) == 1);
    for (uint16_t rs : {256, 512, 1024})
        assert(7 + 8 * MAX_SEGS + recs_per_pkt(rs) * rs <= int(UDP_PAYLOAD_MAX));

    // DISCONNECT: 5 bytes
    auto x = encode_disconnect(7);
    assert(x.size() == 5 && decode_disconnect(x.data(), x.size()) == 7u);
    assert(peek_type(x.data(), x.size()) == MsgType::DISCONNECT);

    std::printf("protocol_test: all checks passed\n");
}
