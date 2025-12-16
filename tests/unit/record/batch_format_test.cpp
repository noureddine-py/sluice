#include "record/batch_format.hpp"

#include <random>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "base/crc32c.hpp"
#include "record/batch_builder.hpp"

namespace rivet::record {
namespace {

constexpr ErrorCode kWire = ErrorCode::protocol_error;
constexpr ErrorCode kDisk = ErrorCode::corrupt_data;

// Recomputes the checksum after a test mutates header or record bytes, so that
// structural checks are exercised independently of the CRC.
void reseal(Bytes& batch) {
    const std::uint32_t crc =
        crc32c(ByteSpan(batch).subspan(kCrcCoverageStart, batch.size() - kCrcCoverageStart));
    store_u32le(batch.data() + kCrcFieldOffset, crc);
}

Bytes build(std::initializer_list<std::string_view> values, std::int64_t ts = 1000) {
    BatchBuilder b{BatchLimits{}};
    for (const std::string_view v : values) {
        EXPECT_TRUE(b.add(RecordInput{.value = as_bytes(v), .timestamp_ms = ts++}).ok());
    }
    return b.finish();
}

std::vector<RecordView> records_of(ByteSpan batch, const BatchHeader& h) {
    std::vector<RecordView> out;
    RecordIterator it(batch, h);
    for (;;) {
        auto rec = it.next();
        EXPECT_TRUE(rec.ok()) << rec.error().to_string();
        if (!rec.ok() || !rec.value()) {
            break;
        }
        out.push_back(std::move(*rec.value()));
    }
    return out;
}

TEST(BatchFormat, BuildValidateIterateRoundTrip) {
    BatchBuilder b{BatchLimits{}};
    const HeaderInput headers[] = {{"trace", as_bytes("abc")}, {"empty", ByteSpan{}}};
    ASSERT_TRUE(b.add({.key = as_bytes("user-7"),
                       .value = as_bytes("v1"),
                       .headers = headers,
                       .timestamp_ms = 500})
                    .ok());
    ASSERT_TRUE(b.add({.value = ByteSpan{}, .timestamp_ms = 900}).ok());
    ASSERT_TRUE(b.add({.key = ByteSpan{}, .value = as_bytes("v3"), .timestamp_ms = 700}).ok());
    EXPECT_EQ(b.record_count(), 3U);
    Bytes batch = b.finish(41);
    EXPECT_TRUE(b.empty()) << "finish resets the builder";

    const auto header = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_TRUE(header.ok()) << header.error().to_string();
    EXPECT_EQ(header->base_offset, 41U);
    EXPECT_EQ(header->record_count, 3U);
    EXPECT_EQ(header->next_offset(), 44U);
    EXPECT_EQ(header->last_offset(), 43U);
    EXPECT_EQ(header->first_timestamp_ms, 500);
    EXPECT_EQ(header->max_timestamp_ms, 900);
    EXPECT_FALSE(header->producer.has_value());
    EXPECT_EQ(header->batch_length, batch.size());

    const auto recs = records_of(batch, *header);
    ASSERT_EQ(recs.size(), 3U);
    EXPECT_EQ(recs[0].offset, 41U);
    ASSERT_TRUE(recs[0].key.has_value());
    EXPECT_EQ(as_string_view(*recs[0].key), "user-7");
    ASSERT_EQ(recs[0].headers.size(), 2U);
    EXPECT_EQ(recs[0].headers[0].name, "trace");
    EXPECT_EQ(as_string_view(recs[0].headers[0].value), "abc");
    EXPECT_TRUE(recs[0].headers[1].value.empty());
    EXPECT_EQ(as_string_view(recs[0].value), "v1");

    EXPECT_FALSE(recs[1].key.has_value()) << "absent key differs from empty key";
    EXPECT_TRUE(recs[1].value.empty());
    EXPECT_EQ(recs[1].timestamp_ms, 900);

    ASSERT_TRUE(recs[2].key.has_value());
    EXPECT_TRUE(recs[2].key->empty());
    EXPECT_EQ(recs[2].offset, 43U);
}

TEST(BatchFormat, AssignBaseOffsetKeepsBatchValid) {
    Bytes batch = build({"a", "b"});
    assign_base_offset(batch, 1'000'000);
    const auto h = validate_batch(batch, BatchLimits{}, kDisk);
    ASSERT_TRUE(h.ok()) << h.error().to_string();
    EXPECT_EQ(h->base_offset, 1'000'000U);
    EXPECT_EQ(records_of(batch, *h).back().offset, 1'000'001U);
}

TEST(BatchFormat, ProducerFieldsRoundTrip) {
    BatchBuilder b{BatchLimits{}};
    ASSERT_TRUE(b.add({.value = as_bytes("x"), .timestamp_ms = 1}).ok());
    const ProducerInfo p{.producer_id = 77, .producer_epoch = 3, .base_sequence = 12};
    const Bytes batch = b.finish(0, p);
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_TRUE(h.ok());
    ASSERT_TRUE(h->producer.has_value());
    EXPECT_EQ(*h->producer, p);
}

// Every byte covered by the checksum is protected: flipping any of them is
// detected, either by the CRC or by a structural check that runs first.
TEST(BatchFormat, AnyCoveredByteFlipIsDetected) {
    const Bytes original = build({"payload-one", "payload-two"});
    for (std::size_t i = kCrcCoverageStart; i < original.size(); ++i) {
        Bytes copy = original;
        copy[i] ^= std::byte{0x01};
        EXPECT_FALSE(validate_batch(copy, BatchLimits{}, kDisk).ok()) << "byte " << i;
    }
}

TEST(BatchFormat, ChecksumMismatchIsReportedWithCode) {
    Bytes batch = build({"abc"});
    batch.back() ^= std::byte{0xFF};
    const auto h = decode_batch_header(batch, BatchLimits::kMaxBatchBytesCap, kDisk);
    ASSERT_TRUE(h.ok()) << "header is intact";
    const Status s = verify_batch_checksum(batch, *h, kDisk);
    ASSERT_FALSE(s.ok());
    EXPECT_EQ(s.code(), ErrorCode::corrupt_data);
    EXPECT_NE(s.error().message().find("checksum mismatch"), std::string::npos);
}

struct HeaderCase {
    const char* name;
    std::size_t field;  // byte position to overwrite
    int width;          // 2, 4 or 8
    std::uint64_t value;
    ErrorCode expected;
    const char* message_fragment;
};

class BatchHeaderRejection : public ::testing::TestWithParam<HeaderCase> {};

TEST_P(BatchHeaderRejection, RejectsWithDiagnostic) {
    const HeaderCase& c = GetParam();
    Bytes batch = build({"x", "y"});
    switch (c.width) {
        case 2:
            store_u16le(batch.data() + c.field, static_cast<std::uint16_t>(c.value));
            break;
        case 4:
            store_u32le(batch.data() + c.field, static_cast<std::uint32_t>(c.value));
            break;
        default:
            store_u64le(batch.data() + c.field, c.value);
            break;
    }
    reseal(batch);
    const auto h = decode_batch_header(batch, BatchLimits{}.max_batch_bytes, kWire);
    ASSERT_FALSE(h.ok()) << c.name;
    EXPECT_EQ(h.code(), c.expected) << h.error().to_string();
    EXPECT_NE(h.error().message().find(c.message_fragment), std::string::npos)
        << h.error().to_string();
}

INSTANTIATE_TEST_SUITE_P(
    Fields, BatchHeaderRejection,
    ::testing::Values(
        HeaderCase{"magic", 0, 4, 0xDEADBEEF, kWire, "bad batch magic"},
        HeaderCase{"short_length", 4, 4, 10, kWire, "shorter than the header"},
        HeaderCase{"huge_length", 4, 4, 0xFFFFFFFF, kWire, "exceeds the format limit"},
        HeaderCase{"over_limit", 4, 4, (4U << 20U) + 1, ErrorCode::record_too_large,
                   "exceeds limit"},
        HeaderCase{"version", 12, 2, 2, ErrorCode::unsupported_format, "version 2"},
        HeaderCase{"unknown_attr", 14, 2, 0x0100, kWire, "unknown batch attributes"},
        HeaderCase{"compression", 14, 2, 0x0002, ErrorCode::unsupported, "compression"},
        HeaderCase{"zero_records", 24, 4, 0, kWire, "no records"},
        HeaderCase{"reserved1", 28, 4, 1, kWire, "reserved"},
        HeaderCase{"reserved2", 58, 2, 1, kWire, "reserved"},
        HeaderCase{"offset_overflow", 16, 8, 0x7FFFFFFFFFFFFFFFULL, kWire, "overflow"},
        HeaderCase{"ts_order", 40, 8, 0, kWire, "precedes"},
        HeaderCase{"producer_no_attr", 48, 8, 9, kWire, "without the producer attribute"}),
    [](const auto& p) { return std::string(p.param.name); });

TEST(BatchFormat, OversizedLengthIsCorruptionInStorageContext) {
    Bytes batch = build({"x"});
    store_u32le(batch.data() + 4, BatchLimits::kMaxBatchBytesCap + 1);
    const auto h = decode_batch_header(batch, BatchLimits::kMaxBatchBytesCap, kDisk);
    EXPECT_EQ(h.code(), ErrorCode::corrupt_data);
}

TEST(BatchFormat, TruncatedHeaderAndBody) {
    const Bytes batch = build({"abcdef"});
    EXPECT_EQ(decode_batch_header(ByteSpan(batch).first(63), 1 << 20, kDisk).code(),
              ErrorCode::corrupt_data);
    const ByteSpan cut = ByteSpan(batch).first(batch.size() - 1);
    EXPECT_FALSE(validate_batch(cut, BatchLimits{}, kWire).ok());
    const auto h = decode_batch_header(cut, 1 << 20, kWire);
    ASSERT_TRUE(h.ok());
    EXPECT_FALSE(verify_batch_checksum(cut, *h, kWire).ok());
}

TEST(BatchFormat, LengthFieldMustMatchSuppliedBytes) {
    Bytes batch = build({"abc"});
    batch.push_back(std::byte{0});
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_FALSE(h.ok());
    EXPECT_NE(h.error().message().find("does not match"), std::string::npos);
}

TEST(BatchFormat, RecordCountLargerThanRecordsPresentIsRejected) {
    Bytes batch = build({"a", "b"});
    store_u32le(batch.data() + 24, 3);
    reseal(batch);
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_FALSE(h.ok());
    EXPECT_EQ(h.code(), kWire);
}

TEST(BatchFormat, RecordCountSmallerThanRecordsPresentIsRejected) {
    Bytes batch = build({"a", "b"});
    store_u32le(batch.data() + 24, 1);
    reseal(batch);
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_FALSE(h.ok());
    EXPECT_NE(h.error().message().find("after the last record"), std::string::npos);
}

TEST(BatchFormat, HostileRecordLengthIsBoundedByBatch) {
    Bytes batch = build({"abc"});
    store_u32le(batch.data() + kBatchHeaderSize, 0x7FFFFFFF);
    reseal(batch);
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_FALSE(h.ok());
    EXPECT_NE(h.error().message().find("truncated"), std::string::npos);
}

TEST(BatchFormat, RecordLengthBelowMinimumIsRejected) {
    Bytes batch = build({"abc"});
    store_u32le(batch.data() + kBatchHeaderSize, 3);
    reseal(batch);
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_FALSE(h.ok());
    EXPECT_NE(h.error().message().find("below minimum"), std::string::npos);
}

TEST(BatchFormat, UnknownRecordAttributeIsRejected) {
    Bytes batch = build({"abc"});
    batch[kBatchHeaderSize + 4] = std::byte{0x80};
    reseal(batch);
    EXPECT_FALSE(validate_batch(batch, BatchLimits{}, kWire).ok());
}

TEST(BatchFormat, FirstTimestampMustMatchFirstRecord) {
    Bytes batch = build({"a", "b"}, 100);
    store_u64le(batch.data() + 32, 99);
    reseal(batch);
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_FALSE(h.ok());
    EXPECT_NE(h.error().message().find("first record timestamp"), std::string::npos);
}

TEST(BatchFormat, ValidatorEnforcesLimitsTighterThanBuilder) {
    const Bytes batch = build({"0123456789"});
    BatchLimits tight;
    tight.max_value_bytes = 5;
    const auto h = validate_batch(batch, tight, kWire);
    ASSERT_FALSE(h.ok());
    EXPECT_EQ(h.code(), ErrorCode::record_too_large);
    EXPECT_NE(h.error().message().find("record at offset 0: value is 10 bytes"), std::string::npos);

    BatchLimits few;
    few.max_records = 1;
    EXPECT_EQ(validate_batch(build({"a", "b"}), few, kWire).code(), ErrorCode::record_too_large);
}

TEST(BatchBuilder, RejectsOversizedFieldsWithoutChangingTheBatch) {
    BatchLimits limits;
    limits.max_value_bytes = 8;
    limits.max_key_bytes = 4;
    limits.max_headers = 1;
    limits.max_metadata_bytes = 6;
    BatchBuilder b(limits);
    ASSERT_TRUE(b.add({.value = as_bytes("ok"), .timestamp_ms = 1}).ok());
    const std::size_t size_before = b.encoded_size();

    EXPECT_EQ(b.add({.value = as_bytes("123456789")}).code(), ErrorCode::record_too_large);
    EXPECT_EQ(b.add({.key = as_bytes("12345"), .value = ByteSpan{}}).code(),
              ErrorCode::record_too_large);
    const HeaderInput two[] = {{"a", ByteSpan{}}, {"b", ByteSpan{}}};
    EXPECT_EQ(b.add({.value = ByteSpan{}, .headers = two}).code(), ErrorCode::record_too_large);
    const HeaderInput big[] = {{"name", as_bytes("value")}};
    EXPECT_EQ(b.add({.value = ByteSpan{}, .headers = big}).code(), ErrorCode::record_too_large);

    EXPECT_EQ(b.record_count(), 1U);
    EXPECT_EQ(b.encoded_size(), size_before);
}

TEST(BatchBuilder, ReportsFullBatchSeparatelyFromOversizedRecord) {
    BatchLimits limits;
    limits.max_records = 2;
    BatchBuilder b(limits);
    ASSERT_TRUE(b.add({.value = as_bytes("1")}).ok());
    ASSERT_TRUE(b.add({.value = as_bytes("2")}).ok());
    EXPECT_EQ(b.add({.value = as_bytes("3")}).code(), ErrorCode::resource_exhausted);

    BatchLimits bytes;
    bytes.max_batch_bytes = 128;
    BatchBuilder c(bytes);
    ASSERT_TRUE(c.add({.value = Bytes(30)}).ok());
    EXPECT_EQ(c.add({.value = Bytes(30)}).code(), ErrorCode::resource_exhausted);
    EXPECT_EQ(c.add({.value = Bytes(60)}).code(), ErrorCode::record_too_large);
    EXPECT_TRUE(validate_batch(c.finish(), bytes, kWire).ok());
}

TEST(BatchLimits, ValidateRejectsZeroAndAboveCap) {
    EXPECT_TRUE(BatchLimits{}.validate().ok());
    BatchLimits zero;
    zero.max_records = 0;
    EXPECT_EQ(zero.validate().code(), ErrorCode::invalid_argument);
    BatchLimits huge;
    huge.max_batch_bytes = BatchLimits::kMaxBatchBytesCap + 1;
    EXPECT_EQ(huge.validate().code(), ErrorCode::invalid_argument);
    BatchLimits tiny;
    tiny.max_batch_bytes = 70;
    EXPECT_FALSE(tiny.validate().ok());
}

// Seeded random round trip: whatever the builder accepts, the validator
// accepts and the iterator reproduces exactly.
TEST(BatchFormat, RandomRecordsRoundTrip) {
    std::mt19937_64 rng(0x5EED2026);
    for (int iteration = 0; iteration < 200; ++iteration) {
        BatchBuilder b{BatchLimits{}};
        struct Expected {
            std::optional<std::string> key;
            std::string value;
            std::vector<std::pair<std::string, std::string>> headers;
            std::int64_t ts;
        };
        std::vector<Expected> expected;
        const int count = 1 + static_cast<int>(rng() % 20);
        for (int i = 0; i < count; ++i) {
            Expected e;
            if (rng() % 2 == 0) {
                e.key = std::string(rng() % 40, static_cast<char>('a' + rng() % 26));
            }
            e.value = std::string(rng() % 300, static_cast<char>(rng() & 0xFF));
            const int hc = static_cast<int>(rng() % 4);
            for (int j = 0; j < hc; ++j) {
                e.headers.emplace_back("h" + std::to_string(j), std::string(rng() % 10, 'v'));
            }
            e.ts = static_cast<std::int64_t>(rng() % 1'000'000);
            std::vector<HeaderInput> hs;
            for (const auto& [n, v] : e.headers) {
                hs.push_back({n, as_bytes(v)});
            }
            std::optional<ByteSpan> key;
            if (e.key) {
                key = as_bytes(*e.key);
            }
            ASSERT_TRUE(
                b.add({.key = key, .value = as_bytes(e.value), .headers = hs, .timestamp_ms = e.ts})
                    .ok());
            expected.push_back(std::move(e));
        }
        const std::uint64_t base = rng() % 1'000'000;
        const Bytes batch = b.finish(base);
        const auto h = validate_batch(batch, BatchLimits{}, kWire);
        ASSERT_TRUE(h.ok()) << "iteration " << iteration << ": " << h.error().to_string();
        const auto recs = records_of(batch, *h);
        ASSERT_EQ(recs.size(), expected.size());
        for (std::size_t i = 0; i < recs.size(); ++i) {
            EXPECT_EQ(recs[i].offset, base + i);
            EXPECT_EQ(recs[i].timestamp_ms, expected[i].ts);
            EXPECT_EQ(to_string(recs[i].value), expected[i].value);
            EXPECT_EQ(recs[i].key.has_value(), expected[i].key.has_value());
            if (recs[i].key) {
                EXPECT_EQ(to_string(*recs[i].key), *expected[i].key);
            }
            ASSERT_EQ(recs[i].headers.size(), expected[i].headers.size());
            for (std::size_t j = 0; j < recs[i].headers.size(); ++j) {
                EXPECT_EQ(recs[i].headers[j].name, expected[i].headers[j].first);
                EXPECT_EQ(to_string(recs[i].headers[j].value), expected[i].headers[j].second);
            }
        }
    }
}

}  // namespace
}  // namespace rivet::record
