// Exercises the installed SDK end to end: topic administration, a compressed
// produce, a fetch and a consumer-group read with a commit.
//
//   rivet_package_consumer HOST:PORT
//
// Exits 0 when everything round-trips, 1 otherwise.

#include <chrono>
#include <cstdio>
#include <string>
#include <vector>

#include <rivet/rivet.hpp>

namespace {

int fail(const char* step, const rivet::Error& error) {
    std::fprintf(stderr, "package consumer: %s: %s\n", step, error.to_string().c_str());
    return 1;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::fprintf(stderr, "usage: %s HOST:PORT\n", argv[0]);
        return 2;
    }
    const std::string server = argv[1];
    const std::size_t colon = server.rfind(':');
    rivet::ClientOptions options;
    options.host = server.substr(0, colon);
    options.port = static_cast<std::uint16_t>(std::stoul(server.substr(colon + 1)));
    options.client_name = "rivet-package-consumer";

    rivet::Result<rivet::Client> client = rivet::Client::connect(options);
    if (!client) {
        return fail("connect", client.error());
    }
    if (auto created = client->create_topic("package", 2); !created) {
        return fail("create_topic", created.error());
    }

    rivet::Result<rivet::Producer> producer = rivet::Producer::create(
        options, rivet::ProducerOptions{.compression = rivet::Compression::zstd});
    if (!producer) {
        return fail("producer", producer.error());
    }
    std::vector<std::future<rivet::Result<rivet::RecordMetadata>>> acks;
    for (int i = 0; i < 20; ++i) {
        acks.push_back(producer->send(
            "package", rivet::Record{.key = "key-" + std::to_string(i % 4),
                                     .value = std::string(200, 'p') + std::to_string(i)}));
    }
    for (auto& ack : acks) {
        if (auto stored = ack.get(); !stored) {
            return fail("send", stored.error());
        }
    }
    producer->close(std::chrono::seconds(5));

    const std::uint32_t p = rivet::partition_for_key("key-0", 2);
    rivet::Result<rivet::FetchResult> fetched = client->fetch("package", p, 0);
    if (!fetched) {
        return fail("fetch", fetched.error());
    }
    if (fetched->messages.empty() || fetched->messages.front().value.size() < 200) {
        std::fprintf(stderr, "package consumer: unexpected fetch result\n");
        return 1;
    }

    rivet::Result<rivet::Consumer> consumer = rivet::Consumer::create(
        options, rivet::ConsumerOptions{.group = "package-group", .topics = {"package"}});
    if (!consumer) {
        return fail("consumer", consumer.error());
    }
    std::size_t received = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (received < 20 && std::chrono::steady_clock::now() < deadline) {
        rivet::Result<std::vector<rivet::Message>> batch =
            consumer->poll(std::chrono::milliseconds(200));
        if (!batch) {
            return fail("poll", batch.error());
        }
        received += batch->size();
    }
    if (const rivet::Status committed = consumer->commit(); !committed) {
        return fail("commit", committed.error());
    }
    if (const rivet::Status left = consumer->close(); !left) {
        return fail("close", left.error());
    }
    if (received != 20) {
        std::fprintf(stderr, "package consumer: received %zu of 20 records\n", received);
        return 1;
    }
    std::printf("package consumer: ok (sdk %s, %zu records)\n",
                std::string(rivet::sdk_version()).c_str(), received);
    return 0;
}
