// Reads payment events as a member of a consumer group.
//
//   rivet_example_consumer [HOST:PORT] [GROUP]
//
// Joins GROUP (default "payment-auditors") on the topic "payments", reads
// until it has caught up with the end of every partition as it was at
// startup (or 30 s pass), committing after each batch it has processed, and
// prints how many payments it read and their total. Run several at once with
// the same group and the partitions are shared between them; run it again
// and it continues from the committed positions.

#include <chrono>
#include <cstdio>
#include <map>
#include <string>

#include <rivet/rivet.hpp>

namespace {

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
    client.client_name = "rivet-example-consumer";
    if (argc > 1 && !parse_server(argv[1], client)) {
        std::fprintf(stderr, "usage: %s [HOST:PORT] [GROUP]\n", argv[0]);
        return 2;
    }
    const std::string group = argc > 2 ? argv[2] : "payment-auditors";

    // Where each partition ends now: the consumer stops once it gets there.
    std::map<rivet::TopicPartition, std::uint64_t> end;
    {
        rivet::Result<rivet::Client> admin = rivet::Client::connect(client);
        if (!admin) {
            std::fprintf(stderr, "cannot connect: %s\n", admin.error().to_string().c_str());
            return 1;
        }
        const rivet::Result<rivet::TopicInfo> topic = admin->describe_topic("payments");
        if (!topic) {
            std::fprintf(stderr, "cannot describe payments: %s\n",
                         topic.error().to_string().c_str());
            return 1;
        }
        for (const rivet::PartitionInfo& p : topic->partitions) {
            end[{.topic = "payments", .partition = p.index}] = p.high_watermark;
        }
    }

    rivet::Result<rivet::Consumer> consumer = rivet::Consumer::create(
        client, rivet::ConsumerOptions{.group = group, .topics = {"payments"}});
    if (!consumer) {
        std::fprintf(stderr, "cannot join %s: %s\n", group.c_str(),
                     consumer.error().to_string().c_str());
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

    std::size_t payments = 0;
    long long total = 0;
    const auto give_up = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (std::chrono::steady_clock::now() < give_up) {
        rivet::Result<std::vector<rivet::Message>> batch =
            consumer->poll(std::chrono::milliseconds(500));
        if (!batch) {
            std::fprintf(stderr, "poll: %s\n", batch.error().to_string().c_str());
            continue;  // the consumer stays usable; a later poll retries
        }
        for (const rivet::Message& m : *batch) {
            ++payments;
            total += std::atoll(m.value.c_str());
        }
        // Commit only what has been processed: positions are the next offset
        // to read. A failed commit (a rebalance, a lost connection) means
        // these records may be delivered again, never that any are skipped.
        if (!batch->empty()) {
            if (const rivet::Status committed = consumer->commit(); !committed) {
                std::fprintf(stderr, "commit: %s\n", committed.error().to_string().c_str());
            }
        }
        if (caught_up()) {
            break;
        }
    }
    const bool done = caught_up();
    std::printf("consumed %zu payments, total amount %lld\n", payments, total);
    if (const rivet::Status left = consumer->close(); !left) {
        std::fprintf(stderr, "leave: %s\n", left.error().to_string().c_str());
    }
    return done ? 0 : 1;
}
