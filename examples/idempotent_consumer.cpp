// The idempotent consumer pattern of docs/contracts/consumer-groups.md
// section 7, with a local file as the sink instead of a database.
//
//   rivet_example_idempotent_consumer [HOST:PORT] --sink FILE [--skip-commit]
//
// Applies payments from the topic "payments" to a balance. Delivery is
// at-least-once: after a crash, a rebalance or a lost commit, records are
// offered again. The side effect is therefore made conditional on the
// record's identity (topic, partition, offset), and that identity is stored
// atomically with the effect: each applied payment is one line
//
//     <topic> <partition> <offset> <amount>
//
// appended with a single write and made durable with fdatasync before the
// next one. The file is both the ledger and the set of applied records, so
// there is no window in which the effect exists without its key. On startup
// the file is read back; a torn last line (a crash mid-write) is ignored,
// which is correct because its fdatasync never returned.
//
// --skip-commit simulates a consumer that crashes after applying but before
// committing: run it, then run again without the flag, and the second run is
// offered the same records and applies none of them twice.

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <tuple>
#include <unistd.h>

#include <rivet/rivet.hpp>

namespace {

using Key = std::tuple<std::string, std::uint32_t, std::uint64_t>;

class PaymentSink {
  public:
    explicit PaymentSink(const std::string& path) {
        std::ifstream in(path);
        std::string line;
        while (std::getline(in, line)) {
            if (in.eof()) {
                break;  // no newline: a torn last line, never made durable
            }
            std::istringstream fields(line);
            std::string topic;
            std::uint32_t partition = 0;
            std::uint64_t offset = 0;
            long long amount = 0;
            if (fields >> topic >> partition >> offset >> amount) {
                applied_.emplace(topic, partition, offset);
                balance_ += amount;
            }
        }
        fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    }
    PaymentSink(const PaymentSink&) = delete;
    PaymentSink& operator=(const PaymentSink&) = delete;
    ~PaymentSink() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }

    [[nodiscard]] bool ok() const { return fd_ >= 0; }

    enum class Outcome { applied, duplicate, failed };

    // Applies the payment unless it was applied before. `failed` means the
    // ledger could not be written; the caller must stop without committing,
    // since the record's effect may or may not be durable.
    Outcome apply(const rivet::Message& m) {
        const Key key{m.topic, m.partition, m.offset};
        if (applied_.contains(key)) {
            return Outcome::duplicate;
        }
        const long long amount = std::atoll(m.value.c_str());
        const std::string line = m.topic + " " + std::to_string(m.partition) + " "
                                 + std::to_string(m.offset) + " " + std::to_string(amount) + "\n";
        if (::write(fd_, line.data(), line.size()) != static_cast<ssize_t>(line.size())
            || ::fdatasync(fd_) != 0) {
            return Outcome::failed;
        }
        applied_.insert(key);
        balance_ += amount;
        return Outcome::applied;
    }

    [[nodiscard]] long long balance() const { return balance_; }

  private:
    std::set<Key> applied_;
    long long balance_ = 0;
    int fd_ = -1;
};

bool parse_server(const std::string& text, rivet::ClientOptions& options) {
    const std::size_t colon = text.rfind(':');
    if (colon == std::string::npos || colon == 0 || colon + 1 == text.size()) {
        return false;
    }
    try {
        const unsigned long port = std::stoul(text.substr(colon + 1));
        if (port == 0 || port > 65535) {
            return false;
        }
        options.port = static_cast<std::uint16_t>(port);
    } catch (const std::exception&) {
        return false;
    }
    options.host = text.substr(0, colon);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    rivet::ClientOptions client;
    client.client_name = "rivet-example-idempotent";
    std::string sink_path;
    bool skip_commit = false;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--sink" && i + 1 < argc) {
            sink_path = argv[++i];
        } else if (arg == "--skip-commit") {
            skip_commit = true;
        } else if (!parse_server(arg, client)) {
            sink_path.clear();
            break;
        }
    }
    if (sink_path.empty()) {
        std::fprintf(stderr, "usage: %s [HOST:PORT] --sink FILE [--skip-commit]\n", argv[0]);
        return 2;
    }
    PaymentSink sink(sink_path);
    if (!sink.ok()) {
        std::fprintf(stderr, "cannot open %s: %s\n", sink_path.c_str(), std::strerror(errno));
        return 1;
    }

    // Read up to where the log ends now.
    std::map<rivet::TopicPartition, std::uint64_t> end;
    {
        rivet::Result<rivet::Client> admin = rivet::Client::connect(client);
        if (!admin) {
            std::fprintf(stderr, "cannot connect: %s\n", admin.error().to_string().c_str());
            return 1;
        }
        const rivet::Result<rivet::TopicInfo> topic = admin->describe_topic("payments");
        if (!topic) {
            std::fprintf(stderr, "describe: %s\n", topic.error().to_string().c_str());
            return 1;
        }
        for (const rivet::PartitionInfo& p : topic->partitions) {
            end[{.topic = "payments", .partition = p.index}] = p.high_watermark;
        }
    }

    rivet::Result<rivet::Consumer> consumer = rivet::Consumer::create(
        client, rivet::ConsumerOptions{.group = "payment-ledger", .topics = {"payments"}});
    if (!consumer) {
        std::fprintf(stderr, "cannot join: %s\n", consumer.error().to_string().c_str());
        return 1;
    }
    const auto caught_up = [&] {
        for (const rivet::TopicPartition& tp : consumer->assignment()) {
            const std::optional<std::uint64_t> position = consumer->position(tp);
            if (!position || *position < end[tp]) {
                return false;
            }
        }
        return true;
    };

    std::size_t applied = 0;
    std::size_t duplicates = 0;
    const auto give_up = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (!caught_up() && std::chrono::steady_clock::now() < give_up) {
        rivet::Result<std::vector<rivet::Message>> batch =
            consumer->poll(std::chrono::milliseconds(500));
        if (!batch) {
            std::fprintf(stderr, "poll: %s\n", batch.error().to_string().c_str());
            continue;
        }
        for (const rivet::Message& m : *batch) {
            switch (sink.apply(m)) {
                case PaymentSink::Outcome::applied:
                    ++applied;
                    break;
                case PaymentSink::Outcome::duplicate:
                    ++duplicates;
                    break;
                case PaymentSink::Outcome::failed:
                    std::fprintf(stderr, "ledger write failed: %s\n", std::strerror(errno));
                    return 1;  // nothing past the last durable line is committed
            }
        }
        // The commit may fail (a rebalance fences it, the connection drops):
        // that only means these records come back, and the sink ignores them.
        if (!batch->empty() && !skip_commit) {
            if (const rivet::Status committed = consumer->commit(); !committed) {
                std::fprintf(stderr, "commit (harmless): %s\n",
                             committed.error().to_string().c_str());
            }
        }
    }
    const bool done = caught_up();
    std::printf("applied %zu new payments, ignored %zu duplicates; balance %lld\n", applied,
                duplicates, sink.balance());
    if (const rivet::Status left = consumer->close(); !left) {
        std::fprintf(stderr, "leave: %s\n", left.error().to_string().c_str());
    }
    return done ? 0 : 1;
}
