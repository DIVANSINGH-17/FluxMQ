#include "core/broker.hpp"

#include <cstdlib>
#include <future>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <vector>

namespace {

void check(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template<class Exception, class Operation>
void expect_error(Operation operation, const char* message) {
    try {
        operation();
    } catch (const Exception&) {
        return;
    }
    throw std::runtime_error(message);
}

void test_independent_consumers() {
    fluxmq::Broker broker;
    check(broker.create_topic("orders"), "create orders");
    check(!broker.read("orders", 0), "new topic starts at end");

    check(broker.append("orders", "placed") == 0, "first record gets offset zero");
    fluxmq::Offset inventory = 0;
    fluxmq::Offset analytics = 0;
    check(broker.read("orders", inventory) == "placed", "inventory reads first record");
    ++inventory;
    check(!broker.read("orders", inventory), "inventory caught up");
    check(broker.append("orders", "shipped") == 1, "second record gets offset one");
    check(broker.read("orders", inventory) == "shipped", "resume at previous end");
    check(broker.read("orders", analytics) == "placed", "analytics can replay");

    check(!broker.create_topic("orders"), "duplicate creation reported");
    check(broker.read("orders", 1) == "shipped", "duplicate preserves log");
    check(broker.create_topic("alerts"), "create second topic");
    check(broker.append("alerts", "") == 0, "second topic starts at zero");
    const auto empty = broker.read("alerts", 0);
    check(empty && empty->empty(), "empty payload is a record");
}

void test_invalid_requests() {
    fluxmq::Broker broker;
    expect_error<std::invalid_argument>([&] { (void)broker.create_topic(""); }, "reject empty name");
    expect_error<std::out_of_range>([&] { (void)broker.append("missing", "x"); }, "reject unknown append");
    expect_error<std::out_of_range>([&] { (void)broker.read("missing", 0); }, "reject unknown read");
    check(broker.create_topic("missing"), "failed lookup leaves topic absent");
    expect_error<std::out_of_range>([&] { (void)broker.read("missing", 1); }, "reject future offset");
    expect_error<std::out_of_range>([&] {
        (void)broker.read("missing", std::numeric_limits<fluxmq::Offset>::max());
    }, "reject maximum offset");
}

void test_partition_boundaries() {
    fluxmq::Broker broker;
    expect_error<std::invalid_argument>([&] { (void)broker.create_topic("orders", 0); }, "zero partitions");
    expect_error<std::invalid_argument>([&] {
        (void)broker.create_topic("orders", fluxmq::Broker::max_partitions + 1);
    }, "too many partitions");
    expect_error<std::out_of_range>([&] { (void)broker.partition_count("orders"); }, "topic absent");
    check(broker.create_topic("orders", 3), "create partitioned topic");
    check(!broker.create_topic("orders", 3), "repeat creation");
    expect_error<fluxmq::PartitionCountMismatch>([&] {
        (void)broker.create_topic("orders", 4);
    }, "reject changing the partition count");
    check(broker.partition_count("orders") == 3, "count stays fixed");
    expect_error<fluxmq::InvalidPartition>([&] { (void)broker.append("orders", "bad", 3); }, "bad append");
    expect_error<fluxmq::InvalidPartition>([&] { (void)broker.read("orders", 0, 3); }, "bad read");
    expect_error<fluxmq::InvalidPartition>([&] { (void)broker.poll("orders", "g", 3); }, "bad poll");
    expect_error<fluxmq::InvalidPartition>([&] { (void)broker.position("orders", "g", 3); }, "bad position");
    expect_error<fluxmq::InvalidPartition>([&] { (void)broker.commit("orders", "g", 0, 0, 3); }, "bad commit");
    check(broker.append("orders", "placed", 2) == 0, "last partition starts at zero");
    check(broker.append("orders", "coffee") == 0, "default partition starts at zero");
    check(broker.append("orders", "paid", 2) == 1, "local append order");
    check(broker.read("orders", 0, 0) == "coffee", "default targets partition zero");
    check(broker.read("orders", 1, 2) == "paid", "second event on the last partition");
    check(!broker.read("orders", 1) && !broker.read("orders", 0, 1), "independent ends");
    expect_error<fluxmq::InvalidOffset>([&] { (void)broker.read("orders", 1, 1); }, "empty partition");
}

void test_partition_deliveries() {
    fluxmq::Broker broker;
    check(broker.create_topic("tickets", 2), "two kitchen stations");
    check(broker.append("tickets", "Pizza", 0) == 0, "pizza order");
    check(broker.append("tickets", "Coffee", 1) == 0, "coffee order");
    const auto pizza = broker.poll("tickets", "kitchen", 0);
    const auto coffee = broker.poll("tickets", "kitchen", 1);
    check(pizza && coffee && pizza->payload == "Pizza" && coffee->payload == "Coffee",
          "the same group can work on two partitions");
    expect_error<fluxmq::InvalidReceipt>([&] {
        (void)broker.commit("tickets", "kitchen", 0, pizza->receipt, 1);
    }, "the pizza receipt cannot commit coffee at the same offset");
    check(broker.commit("tickets", "kitchen", 0, coffee->receipt, 1) == 1, "finish coffee first");
    check(broker.position("tickets", "kitchen", 1) == 1, "coffee progress");
    check(broker.position("tickets", "kitchen", 0) == 0, "pizza still pending");
    check(broker.position("tickets", "billing", 1) == 0, "billing still pending");
    expect_error<fluxmq::GroupBusy>([&] { (void)broker.poll("tickets", "kitchen", 0); },
                                    "coffee commit preserves pizza lease");
    check(broker.commit("tickets", "kitchen", 0, pizza->receipt, 0) == 1, "finish pizza");
}

void test_payload_ownership() {
    const std::string original{"a\0b", 3};
    std::optional<std::string> saved;
    {
        fluxmq::Broker broker;
        check(broker.create_topic("bytes"), "create bytes topic");
        auto producer_buffer = original;
        check(broker.append("bytes", producer_buffer) == 0, "append binary payload");
        producer_buffer.clear();
        saved = broker.read("bytes", 0);
        check(saved == original, "broker owns all payload bytes");
        saved->front() = 'z';
        check(broker.read("bytes", 0) == original, "consumer mutation is isolated");
    }
    check(saved == std::string("z\0b", 3), "consumer owns result after broker destruction");
}

void test_shared_broker() {
    fluxmq::Broker broker;
    constexpr int producers = 4;
    constexpr int records_per_producer = 100;
    std::vector<std::future<bool>> results;
    for (int id = 0; id < producers; ++id) {
        results.push_back(std::async(std::launch::async, [&broker, id] {
            const bool created = broker.create_topic("shared");
            for (int i = 0; i < records_per_producer; ++i) {
                const auto payload = std::to_string(id) + "/" + std::to_string(i);
                const auto offset = broker.append("shared", payload);
                check(broker.read("shared", offset) == payload, "offset refers to the wrong record");
            }
            return created;
        }));
    }
    int creators = 0;
    for (auto& result : results) {
        if (result.get()) {
            ++creators;
        }
    }
    check(creators == 1, "exactly one producer should create the topic");
    check(!broker.read("shared", producers * records_per_producer), "unexpected log length");
}

void test_delivery_expiry_and_retries() {
    fluxmq::Broker::Clock::time_point now{};
    fluxmq::Broker broker(std::nullopt, [&now] { return now; });
    check(broker.create_topic("orders"), "create consumer topic");
    check(!broker.poll("orders", "kitchen"), "empty topic should be caught up");
    check(broker.append("orders", "Pizza") == 0, "append first order");
    check(broker.append("orders", "") == 1, "append empty record");
    const auto first = broker.poll("orders", "kitchen");
    check(first && first->offset == 0 && first->payload == "Pizza", "first poll");
    check(broker.position("orders", "kitchen") == 0, "poll must leave position unchanged");
    now += fluxmq::Broker::lease_duration - std::chrono::milliseconds(1);
    expect_error<fluxmq::GroupBusy>([&] { (void)broker.poll("orders", "kitchen"); },
                                    "live lease must block a competing poll");
    now += std::chrono::milliseconds(1);
    expect_error<fluxmq::InvalidReceipt>([&] {
        (void)broker.commit("orders", "kitchen", 0, first->receipt);
    }, "lease must expire at the deadline");
    const auto retry = broker.poll("orders", "kitchen");
    check(retry && retry->offset == 0 && retry->payload == first->payload &&
          retry->receipt != first->receipt, "redelivery must issue a fresh receipt");
    expect_error<fluxmq::InvalidReceipt>([&] {
        (void)broker.commit("orders", "kitchen", 0, first->receipt);
    }, "old worker must not commit a reassigned record");
    expect_error<fluxmq::InvalidReceipt>([&] {
        (void)broker.commit("orders", "kitchen", 1, retry->receipt);
    }, "cannot skip a record");
    check(broker.commit("orders", "kitchen", 0, retry->receipt) == 1, "commit first order");
    const auto second = broker.poll("orders", "kitchen");
    check(second && second->offset == 1 && second->payload.empty(), "poll empty record");
    check(broker.commit("orders", "kitchen", 0, retry->receipt) == 1, "retry last commit");
    check(broker.commit("orders", "kitchen", 1, second->receipt) == 2, "newer lease survived retry");
    check(!broker.poll("orders", "kitchen"), "caught up after two commits");
    expect_error<fluxmq::InvalidReceipt>([&] {
        (void)broker.commit("orders", "kitchen", 0, retry->receipt);
    }, "old commit must not rewind progress");
    check(broker.position("orders", "kitchen") == 2, "position after rejected rewind");
    check(broker.position("orders", "analytics") == 0, "independent groups");
    expect_error<std::invalid_argument>([&] { (void)broker.poll("orders", ""); }, "empty group");
}

} // namespace

int main() {
    try {
        test_independent_consumers();
        test_invalid_requests();
        test_partition_boundaries();
        test_partition_deliveries();
        test_payload_ownership();
        test_shared_broker();
        test_delivery_expiry_and_retries();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}
