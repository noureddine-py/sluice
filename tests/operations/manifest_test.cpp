// The backup manifest codec and the SHA-256 it relies on.

#include "operations/manifest.hpp"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "operations/sha256.hpp"

namespace rivet::operations {
namespace {

using ::testing::HasSubstr;

TEST(Sha256Test, MatchesKnownDigests) {
    EXPECT_EQ(sha256_hex(as_bytes("")).value(),
              "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    EXPECT_EQ(sha256_hex(as_bytes("abc")).value(),
              "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

Manifest sample() {
    Manifest m;
    m.created_ms = 1'700'000'000'000;
    m.data_format = "rivet-data-directory 1";
    m.incarnation = 4;
    m.metadata_log_start = 12;
    m.metadata_log_end = 40;
    m.snapshot_applied_offset = 30;
    m.topics = {{1, "orders", 2, storage::Durability::fsync},
                {3, "events", 1, storage::Durability::os_buffered}};
    m.partitions = {{1, 0, 0, 90}, {1, 1, 0, 20}, {3, 0, 5, 13}};
    const std::string digest(64, 'a');
    m.files = {{23, digest, "FORMAT"},
               {512, digest, "meta/snapshot"},
               {900, digest, "meta/log/00000000000000000012.log"},
               {48, digest, "meta/log/00000000000000000012.idx"},
               {1000, digest, "topics/1/0/00000000000000000000.log"},
               {300, digest, "topics/3/0/00000000000000000005.log"}};
    return m;
}

TEST(ManifestTest, RoundTrips) {
    const std::string text = encode_manifest(sample()).value();
    EXPECT_THAT(text, ::testing::StartsWith("rivet-backup 1\n"));
    EXPECT_EQ(decode_manifest(text).value(), sample());
    Manifest none = sample();
    none.snapshot_applied_offset.reset();
    EXPECT_EQ(decode_manifest(encode_manifest(none).value()).value(), none);
}

TEST(ManifestTest, RejectsTruncationEditsAndOtherVersions) {
    const std::string text = encode_manifest(sample()).value();
    EXPECT_THAT(decode_manifest(text.substr(0, text.size() - 1)).error().message(),
                HasSubstr("truncated"));
    EXPECT_THAT(decode_manifest(text.substr(0, text.find("file "))).error().message(),
                HasSubstr("no end line"));
    std::string edited = text;
    edited.replace(edited.find("orders"), 6, "ordery");
    EXPECT_THAT(decode_manifest(edited).error().message(), HasSubstr("digest mismatch"));

    // A newer manifest version is refused as unsupported, not as damage.
    Manifest m = sample();
    std::string v2 = encode_manifest(m).value();
    v2.replace(0, 14, "rivet-backup 2");
    const std::string body = v2.substr(0, v2.rfind("end "));
    v2 = body + "end " + sha256_hex(as_bytes(body)).value() + "\n";
    EXPECT_EQ(decode_manifest(v2).code(), ErrorCode::unsupported_format);
}

TEST(ManifestTest, OnlyBackupPathsAreAccepted) {
    for (const std::string_view ok :
         {"FORMAT", "meta/snapshot", "meta/log/00000000000000000000.log",
          "topics/12/3/00000000000000000040.idx"}) {
        EXPECT_TRUE(is_backup_path(ok)) << ok;
    }
    for (const std::string_view bad :
         {"", "/etc/passwd", "../FORMAT", "meta/../../x", "topics/1/0/../../../x",
          "topics/01/0/00000000000000000000.log", "topics/1/0/x.log", "LOCK",
          "meta/log/00000000000000000000.log/x", "topics/a/0/00000000000000000000.log"}) {
        EXPECT_FALSE(is_backup_path(bad)) << bad;
    }

    // A manifest naming a path outside the layout is refused as a whole.
    Manifest m = sample();
    m.files.push_back({1, std::string(64, 'b'), "../../outside"});
    EXPECT_EQ(decode_manifest(encode_manifest(m).value()).code(), ErrorCode::corrupt_data);
    m = sample();
    m.files.push_back({1, std::string(64, 'b'), "topics/9/0/00000000000000000000.log"});
    EXPECT_THAT(decode_manifest(encode_manifest(m).value()).error().message(),
                HasSubstr("belongs to no listed partition"));
}

}  // namespace
}  // namespace rivet::operations
