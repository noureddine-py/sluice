// Publishes payment events with rivet::Producer.
//
//   rivet_example_producer [HOST:PORT] [COUNT]
//
// Creates the topic "payments" (3 partitions) if it does not exist, sends
// COUNT payments (default 100) keyed by account, so that all payments of one
// account land in one partition in the order they were sent, and waits for
// every acknowledgement. Each payment's value is its amount; a header carries
// an event id that downstream consumers can deduplicate on. The producer is
// idempotent: a batch whose acknowledgement is lost with the connection is
// sent again and stored once.

#include <chrono>
#include <cstdio>
#include <future>
#include <string>
#include <vector>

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
    client.client_name = "rivet-example-producer";
    if (argc > 1 && !parse_server(argv[1], client)) {
        std::fprintf(stderr, "usage: %s [HOST:PORT] [COUNT]\n", argv[0]);
        return 2;
    }
    const int count = argc > 2 ? std::atoi(argv[2]) : 100;

    // Topic administration goes through a plain Client.
    {
        rivet::Result<rivet::Client> admin = rivet::Client::connect(client);
        if (!admin) {
            std::fprintf(stderr, "cannot connect: %s\n", admin.error().to_string().c_str());
            return 1;
        }
        const rivet::Result<rivet::TopicInfo> created = admin->create_topic("payments", 3);
        if (!created && created.code() != rivet::ErrorCode::already_exists) {
            std::fprintf(stderr, "cannot create the topic: %s\n",
                         created.error().to_string().c_str());
            return 1;
        }
    }

    rivet::Result<rivet::Producer> producer = rivet::Producer::create(
        client, rivet::ProducerOptions{.linger = std::chrono::milliseconds(10),
                                       .compression = rivet::Compression::zstd,
                                       .idempotent = true});
    if (!producer) {
        std::fprintf(stderr, "cannot connect: %s\n", producer.error().to_string().c_str());
        return 1;
    }

    std::vector<std::future<rivet::Result<rivet::RecordMetadata>>> acks;
    acks.reserve(static_cast<std::size_t>(count));
    for (int i = 0; i < count; ++i) {
        rivet::Record payment;
        payment.key = "account-" + std::to_string(i % 10);
        payment.value = std::to_string(i + 1);  // the amount
        payment.headers.push_back({"event-id", "payment-" + std::to_string(i)});
        acks.push_back(producer->send("payments", std::move(payment)));
    }
    if (const rivet::Status flushed = producer->flush(std::chrono::seconds(30)); !flushed) {
        std::fprintf(stderr, "flush: %s\n", flushed.error().to_string().c_str());
    }

    int failed = 0;
    for (auto& ack : acks) {
        const rivet::Result<rivet::RecordMetadata> stored = ack.get();
        if (stored) {
            continue;
        }
        ++failed;
        // not_sent: never reached the server, safe to send again.
        // outcome_unknown: may have been stored; sending again may duplicate.
        // Anything else: the server refused it and stored nothing.
        std::fprintf(stderr, "payment failed: %s\n", stored.error().to_string().c_str());
    }
    std::printf("published %d payments (%d failed)\n", count - failed, failed);
    producer->close(std::chrono::seconds(5));
    return failed == 0 ? 0 : 1;
}
