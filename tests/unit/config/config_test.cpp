#include <cstdlib>
#include <fstream>
#include <sstream>

#include <gtest/gtest.h>

#include "config/config_file.hpp"
#include "config/settings.hpp"

namespace rivet::config {
namespace {

using namespace std::chrono_literals;

TEST(ConfigFile, ParsesSectionsCommentsAndQuotes) {
    const auto entries = parse_config(
        "# leading comment\n"
        "\n"
        "[server]\n"
        "port = 7400   # inline comment\n"
        "listen_address = \"0.0.0.0\"\n"
        "  [ storage ]  \n"
        "data_dir = \"/var/lib/rivet # not a comment\"\r\n"
        "escaped = \"a \\\"quoted\\\" \\\\ value\"\n");
    ASSERT_TRUE(entries.ok()) << entries.error().to_string();
    ASSERT_EQ(entries->size(), 4U);
    EXPECT_EQ((*entries)[0].key, "server.port");
    EXPECT_EQ((*entries)[0].value, "7400");
    EXPECT_EQ((*entries)[0].line, 4U);
    EXPECT_EQ((*entries)[1].value, "0.0.0.0");
    EXPECT_EQ((*entries)[2].key, "storage.data_dir");
    EXPECT_EQ((*entries)[2].value, "/var/lib/rivet # not a comment");
    EXPECT_EQ((*entries)[3].value, "a \"quoted\" \\ value");
}

TEST(ConfigFile, RejectsMalformedInputWithLineNumbers) {
    const struct {
        const char* text;
        const char* fragment;
    } cases[] = {
        {"port = 1\n", "line 1: key outside of any [section]"},
        {"[server]\nport\n", "line 2: expected 'key = value'"},
        {"[server]\nPort = 1\n", "line 2: keys use [a-z0-9_]"},
        {"[server]\nport =\n", "line 2: missing value"},
        {"[server]\nport = # nothing\n", "line 2: missing value"},
        {"[server\n", "line 1: unterminated section header"},
        {"[Server]\n", "line 1: section names"},
        {"[server] junk\n", "unexpected text after section header"},
        {"[s]\na = \"open\n", "unterminated quoted value"},
        {"[s]\na = \"x\" y\n", "unexpected text after quoted value"},
        {"[s]\na = \"\\n\"\n", "invalid escape"},
        {"[s]\na = b\"c\n", "unexpected '\"'"},
        {"[s]\na = 1\na = 2\n", "line 3: duplicate key s.a"},
    };
    for (const auto& c : cases) {
        const auto r = parse_config(c.text);
        ASSERT_FALSE(r.ok()) << c.text;
        EXPECT_EQ(r.code(), ErrorCode::invalid_argument);
        EXPECT_NE(r.error().message().find(c.fragment), std::string::npos)
            << "input: " << c.text << "\nerror: " << r.error().message();
    }
}

TEST(ConfigFile, RejectsOversizedInputAndNul) {
    EXPECT_FALSE(parse_config(std::string(kMaxConfigBytes + 1, '#')).ok());
    EXPECT_FALSE(parse_config("[s]\na = " + std::string(kMaxLineBytes, 'x') + "\n").ok());
    EXPECT_FALSE(parse_config(std::string("[s]\na = b\0c\n", 12)).ok());
}

TEST(SettingsValues, SizesAndDurations) {
    EXPECT_EQ(parse_size("16MiB").value(), 16ULL << 20U);
    EXPECT_EQ(parse_size("512").value(), 512U);
    EXPECT_EQ(parse_size("3KiB").value(), 3072U);
    EXPECT_EQ(parse_size("2GiB").value(), 2ULL << 30U);
    EXPECT_FALSE(parse_size("16MB").ok()) << "decimal units are not accepted";
    EXPECT_FALSE(parse_size("-1").ok());
    EXPECT_FALSE(parse_size("99999999999999999999GiB").ok());
    EXPECT_FALSE(parse_size("17179869184GiB").ok()) << "overflow";
    EXPECT_EQ(parse_duration("30s").value(), 30s);
    EXPECT_EQ(parse_duration("250ms").value(), 250ms);
    EXPECT_EQ(parse_duration("5m").value(), 5min);
    EXPECT_EQ(parse_duration("7d").value(), std::chrono::hours(168));
    EXPECT_EQ(parse_duration("0").value(), 0ms);
    EXPECT_FALSE(parse_duration("30").ok()) << "non-zero durations need a unit";
    EXPECT_FALSE(parse_duration("1y").ok());
}

TEST(Settings, SchemaDefaultsSatisfyTheirOwnRanges) {
    const Status s = check_schema();
    EXPECT_TRUE(s.ok()) << s.error().to_string();
}

TEST(Settings, DefaultsAreValidAndDocumentedValues) {
    const DaemonSettings d = default_settings();
    EXPECT_EQ(d.port, 7480U);
    EXPECT_EQ(d.listen_address, "127.0.0.1");
    EXPECT_EQ(d.max_payload_size, 16ULL << 20U);
    EXPECT_EQ(d.handshake_timeout, 10s);
    EXPECT_EQ(d.default_durability, "fsync");
    EXPECT_EQ(d.default_retention, std::chrono::hours(168));
    EXPECT_FALSE(d.allow_insecure_remote);
    // Every default must survive load_settings once the required option is set.
    const auto loaded = load_settings_text("[storage]\ndata_dir = /tmp/x\n");
    ASSERT_TRUE(loaded.ok()) << loaded.error().to_string();
    EXPECT_EQ(loaded->data_dir, "/tmp/x");
}

TEST(Settings, RejectsUnknownKeysTypesAndRanges) {
    const struct {
        const char* text;
        const char* fragment;
    } cases[] = {
        {"[storage]\ndata_dir = d\n[server]\nprot = 1\n", "line 4: unknown option server.prot"},
        {"[storage]\ndata_dir = d\n[server]\nport = 70000\n", "server.port must be in [0, 65535]"},
        {"[storage]\ndata_dir = d\n[server]\nport = abc\n", "not a non-negative integer"},
        {"[storage]\ndata_dir = d\ncreate_data_dir = yes\n", "must be true or false"},
        {"[storage]\ndata_dir = d\n[server]\nmax_payload_size = 1KiB\n",
         "server.max_payload_size must be in [64KiB, 64MiB]"},
        {"[storage]\ndata_dir = d\n[server]\nhandshake_timeout = 10\n", "unit"},
        {"[storage]\ndata_dir = d\n[log]\nlevel = loud\n", "one of debug|info|warn|error"},
        {"[storage]\ndata_dir = d\n[groups]\nmin_session_timeout = 2m\nmax_session_timeout = 1m\n",
         "min_session_timeout exceeds"},
        {"[server]\nport = 1\n", "storage.data_dir is required"},
    };
    for (const auto& c : cases) {
        const auto r = load_settings_text(c.text);
        ASSERT_FALSE(r.ok()) << c.text;
        EXPECT_NE(r.error().message().find(c.fragment), std::string::npos)
            << "input: " << c.text << "\nerror: " << r.error().message();
    }
}

TEST(Settings, OverridesApply) {
    const auto s = load_settings_text(
        "[server]\nport = 0\nio_threads = 8\nidle_timeout = 90s\n"
        "[storage]\ndata_dir = \"/srv/rivet data\"\ncreate_data_dir = true\n"
        "[topic_defaults]\ndurability = os-buffered\nretention = 0\n");
    ASSERT_TRUE(s.ok()) << s.error().to_string();
    EXPECT_EQ(s->port, 0U);
    EXPECT_EQ(s->io_threads, 8U);
    EXPECT_EQ(s->idle_timeout, 90s);
    EXPECT_EQ(s->data_dir, "/srv/rivet data");
    EXPECT_TRUE(s->create_data_dir);
    EXPECT_EQ(s->default_durability, "os-buffered");
    EXPECT_EQ(s->default_retention, 0ms);
}

// The checked-in reference must match the schema. Regenerate with
// RIVET_UPDATE_GOLDEN=1 (or `rivetd --print-config-reference`).
TEST(Settings, ReferenceDocumentIsUpToDate) {
    const std::string path = std::string(RIVET_SOURCE_DIR) + "/docs/reference/configuration.md";
    const std::string generated = configuration_reference();
    const char* update = std::getenv("RIVET_UPDATE_GOLDEN");
    if (update != nullptr && update[0] == '1') {
        std::ofstream(path, std::ios::binary) << generated;
    }
    std::ifstream in(path, std::ios::binary);
    ASSERT_TRUE(in.good()) << "missing " << path;
    std::stringstream current;
    current << in.rdbuf();
    EXPECT_EQ(current.str(), generated)
        << path << " is stale; rerun this test with RIVET_UPDATE_GOLDEN=1";
}

}  // namespace
}  // namespace rivet::config
