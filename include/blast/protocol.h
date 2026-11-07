// protocol.h -- shared BLAST wire format (sender + receiver must use this same file)
// All integers are unsigned, big-endian (network byte order), written field by field.
// Never send raw structs: padding would change sizes.
#pragma once
#include <cstdint>
#include <cstddef>
#include <optional>
#include <string>
#include <vector>

namespace blast {

// ---- Chosen sizes (proposal Section 3) ----
constexpr uint16_t REC_SIZE          = 256;   // default bytes per record (256, 512 or 1024 allowed)
constexpr int      MAX_RECS_PER_PKT  = 5;     // records per DATA packet (team cap; handout allows 16)
constexpr int      MAX_SEGS          = 5;     // segment descriptors per DATA packet
constexpr size_t   UDP_PAYLOAD_MAX   = 1472;  // 1500-byte MTU - 20 IP - 8 UDP: keeps packets unfragmented
constexpr uint16_t M_MIN             = 200;   // blast size limits (handout: 200..10000)
constexpr uint16_t M_MAX             = 10000;
constexpr uint16_t M_DEFAULT         = 1000;
constexpr int      MAX_MISS_RANGES   = 150;   // ranges per REC_MISS
constexpr size_t   MAX_DGRAM         = 2048;  // receive scratch buffer
constexpr int      TIMEOUT_MS        = 500;   // control timeout
constexpr int      MAX_RETRIES       = 30;    // consecutive retransmissions before giving up
                                              // (at 40% loss each way a query/reply pair fails
                                              // 64% of the time; 0.64^31 is about 1 in a million)
constexpr int      BLAST_DEADLINE_MS = 60000; // per-blast repair deadline

enum class MsgType : uint8_t {
    FILE_HDR      = 1,
    FILE_HDR_ACK  = 2,
    DATA          = 3,
    IS_BLAST_OVER = 4,
    REC_MISS      = 5,
    DISCONNECT    = 6,
};
constexpr int MSG_TYPES = 6;   // highest type number

struct Range { uint32_t st; uint32_t end; };  // inclusive record numbers, records start at 1

struct FileHdr    { uint32_t xid; uint64_t file_size; uint16_t rec_size; uint16_t m; std::string name; };
struct FileHdrAck { uint32_t xid; uint16_t rec_size; uint16_t m; };
struct IsBlastOver{ uint32_t xid; uint32_t first; uint32_t last; };
struct RecMiss    { uint32_t xid; uint32_t first; uint32_t last; std::vector<Range> ranges; };
struct DataView   { uint32_t xid; std::vector<Range> segs; const uint8_t* payload; size_t payload_len; };

// ---- Record helpers (records are numbered from 1) ----
inline bool valid_rec_size(uint16_t rs) { return rs == 256 || rs == 512 || rs == 1024; }
inline uint64_t num_records(uint64_t file_size, uint16_t rs = REC_SIZE) { return file_size / rs + (file_size % rs != 0); }
inline uint64_t record_offset(uint32_t k, uint16_t rs = REC_SIZE)       { return uint64_t(k - 1) * rs; }
inline size_t   record_len(uint32_t k, uint64_t file_size, uint16_t rs = REC_SIZE) {
    uint64_t off = record_offset(k, rs);
    uint64_t left = file_size - off;
    return left < rs ? size_t(left) : rs;
}
// Records per DATA packet so the whole datagram (7 + 8*MAX_SEGS header + data)
// fits in one 1500-byte frame: 256 -> 5, 512 -> 2, 1024 -> 1.
inline int recs_per_pkt(uint16_t rs) {
    int n = int((UDP_PAYLOAD_MAX - 7 - 8 * MAX_SEGS) / rs);
    if (n > MAX_RECS_PER_PKT) n = MAX_RECS_PER_PKT;
    return n < 1 ? 1 : n;
}
inline uint32_t records_in(const std::vector<Range>& rs) {
    uint32_t n = 0;
    for (auto& r : rs) n += r.end - r.st + 1;
    return n;
}

// ---- Big-endian writer / reader ----
class Writer {
    std::vector<uint8_t> b_;
public:
    void u8(uint8_t v)   { b_.push_back(v); }
    void u16(uint16_t v) { b_.push_back(uint8_t(v >> 8)); b_.push_back(uint8_t(v)); }
    void u32(uint32_t v) { for (int s = 24; s >= 0; s -= 8) b_.push_back(uint8_t(v >> s)); }
    void u64(uint64_t v) { for (int s = 56; s >= 0; s -= 8) b_.push_back(uint8_t(v >> s)); }
    void bytes(const void* p, size_t n) {
        auto c = static_cast<const uint8_t*>(p);
        b_.insert(b_.end(), c, c + n);
    }
    std::vector<uint8_t> take() { return std::move(b_); }
};

class Reader {
    const uint8_t* p_; size_t n_; size_t i_ = 0; bool ok_ = true;
    bool need(size_t k) { if (!ok_ || n_ - i_ < k) { ok_ = false; return false; } return true; }
public:
    Reader(const uint8_t* p, size_t n) : p_(p), n_(n) {}
    uint8_t  u8()  { if (!need(1)) return 0; return p_[i_++]; }
    uint16_t u16() { if (!need(2)) return 0; uint16_t v = uint16_t(p_[i_] << 8 | p_[i_ + 1]); i_ += 2; return v; }
    uint32_t u32() { if (!need(4)) return 0; uint32_t v = 0; for (int k = 0; k < 4; k++) v = v << 8 | p_[i_++]; return v; }
    uint64_t u64() { if (!need(8)) return 0; uint64_t v = 0; for (int k = 0; k < 8; k++) v = v << 8 | p_[i_++]; return v; }
    bool skip(size_t k) { if (!need(k)) return false; i_ += k; return true; }
    const uint8_t* here() const { return p_ + i_; }
    size_t remaining() const { return n_ - i_; }
    bool good() const { return ok_; }
};

// ---- Encoders (sizes match proposal Sections 4-5) ----
inline std::vector<uint8_t> encode_file_hdr(const FileHdr& h) {      // 19 + L bytes
    Writer w;
    w.u8(uint8_t(MsgType::FILE_HDR)); w.u32(h.xid);
    w.u64(h.file_size); w.u16(h.rec_size); w.u16(h.m);
    w.u16(uint16_t(h.name.size())); w.bytes(h.name.data(), h.name.size());
    return w.take();
}
inline std::vector<uint8_t> encode_file_hdr_ack(const FileHdrAck& a) { // 9 bytes
    Writer w;
    w.u8(uint8_t(MsgType::FILE_HDR_ACK)); w.u32(a.xid);
    w.u16(a.rec_size); w.u16(a.m);
    return w.take();
}
inline std::vector<uint8_t> encode_is_blast_over(const IsBlastOver& q) { // 13 bytes
    Writer w;
    w.u8(uint8_t(MsgType::IS_BLAST_OVER)); w.u32(q.xid);
    w.u32(q.first); w.u32(q.last);
    return w.take();
}
inline std::vector<uint8_t> encode_rec_miss(const RecMiss& r) {      // 15 + 8K bytes
    Writer w;
    w.u8(uint8_t(MsgType::REC_MISS)); w.u32(r.xid);
    w.u32(r.first); w.u32(r.last); w.u16(uint16_t(r.ranges.size()));
    for (auto& g : r.ranges) { w.u32(g.st); w.u32(g.end); }
    return w.take();
}
inline std::vector<uint8_t> encode_disconnect(uint32_t xid) {         // 5 bytes
    Writer w;
    w.u8(uint8_t(MsgType::DISCONNECT)); w.u32(xid);
    return w.take();
}
// payload = the listed records' bytes, in descriptor order
inline std::vector<uint8_t> encode_data(uint32_t xid, const std::vector<Range>& segs,
                                        const uint8_t* payload, size_t len) { // 7 + 8N + len
    Writer w;
    w.u8(uint8_t(MsgType::DATA)); w.u32(xid);
    w.u16(uint16_t(segs.size()));
    for (auto& g : segs) { w.u32(g.st); w.u32(g.end); }
    w.bytes(payload, len);
    return w.take();
}

// ---- Decoders: return nullopt on any malformed packet ----
inline std::optional<MsgType> peek_type(const uint8_t* p, size_t n) {
    if (n < 5) return std::nullopt;               // every message has type + xid
    if (p[0] < 1 || p[0] > MSG_TYPES) return std::nullopt;
    return MsgType(p[0]);
}

inline std::optional<uint32_t> decode_disconnect(const uint8_t* p, size_t n) {
    if (n != 5) return std::nullopt;
    Reader r(p, n);
    if (r.u8() != uint8_t(MsgType::DISCONNECT)) return std::nullopt;
    return r.u32();
}

inline std::optional<FileHdr> decode_file_hdr(const uint8_t* p, size_t n) {
    Reader r(p, n);
    if (r.u8() != uint8_t(MsgType::FILE_HDR)) return std::nullopt;
    FileHdr h;
    h.xid = r.u32(); h.file_size = r.u64(); h.rec_size = r.u16(); h.m = r.u16();
    uint16_t L = r.u16();
    if (!r.good() || L < 1 || L > 255 || r.remaining() != L) return std::nullopt;
    h.name.assign(reinterpret_cast<const char*>(r.here()), L);
    return h;
}

inline std::optional<FileHdrAck> decode_file_hdr_ack(const uint8_t* p, size_t n) {
    if (n != 9) return std::nullopt;
    Reader r(p, n);
    if (r.u8() != uint8_t(MsgType::FILE_HDR_ACK)) return std::nullopt;
    FileHdrAck a; a.xid = r.u32(); a.rec_size = r.u16(); a.m = r.u16();
    return a;
}

inline std::optional<IsBlastOver> decode_is_blast_over(const uint8_t* p, size_t n) {
    if (n != 13) return std::nullopt;
    Reader r(p, n);
    if (r.u8() != uint8_t(MsgType::IS_BLAST_OVER)) return std::nullopt;
    IsBlastOver q; q.xid = r.u32(); q.first = r.u32(); q.last = r.u32();
    if (q.first < 1 || q.first > q.last) return std::nullopt;
    return q;
}

inline std::optional<RecMiss> decode_rec_miss(const uint8_t* p, size_t n) {
    Reader r(p, n);
    if (r.u8() != uint8_t(MsgType::REC_MISS)) return std::nullopt;
    RecMiss m; m.xid = r.u32(); m.first = r.u32(); m.last = r.u32();
    uint16_t K = r.u16();
    if (!r.good() || K > MAX_MISS_RANGES || r.remaining() != size_t(K) * 8) return std::nullopt;
    if (m.first < 1 || m.first > m.last) return std::nullopt;
    uint32_t prev_end = 0;
    for (int i = 0; i < K; i++) {
        Range g{r.u32(), r.u32()};
        // sorted, non-overlapping, inside the blast
        if (g.st > g.end || g.st < m.first || g.end > m.last || (i > 0 && g.st <= prev_end))
            return std::nullopt;
        prev_end = g.end;
        m.ranges.push_back(g);
    }
    return m;
}

// Checks the header only. The receiver must also check payload_len against
// record_len() using the file size, since the final record may be short.
inline std::optional<DataView> decode_data(const uint8_t* p, size_t n) {
    Reader r(p, n);
    if (r.u8() != uint8_t(MsgType::DATA)) return std::nullopt;
    DataView d; d.xid = r.u32();
    uint16_t N = r.u16();
    if (!r.good() || N < 1 || N > MAX_SEGS) return std::nullopt;
    uint32_t prev_end = 0;
    for (int i = 0; i < N; i++) {
        Range g{r.u32(), r.u32()};
        if (!r.good() || g.st < 1 || g.st > g.end || (i > 0 && g.st <= prev_end)) return std::nullopt;
        prev_end = g.end;
        d.segs.push_back(g);
    }
    if (records_in(d.segs) > MAX_RECS_PER_PKT) return std::nullopt;
    d.payload = r.here(); d.payload_len = r.remaining();
    return d;
}

inline const char* type_name(int t) {
    static const char* names[] = {"?", "FILE_HDR", "FILE_HDR_ACK", "DATA", "IS_BLAST_OVER", "REC_MISS", "DISCONNECT"};
    return (t >= 1 && t <= MSG_TYPES) ? names[t] : "?";
}

} // namespace blast
