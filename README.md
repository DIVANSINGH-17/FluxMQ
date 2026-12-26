# FluxMQ

FluxMQ is a learning project to build a distributed append-only message broker from scratch in C++20. Standalone mode supports partitioned topics, in-memory or persistent logs, reads by offset and consumer groups. [Replication mode](#replicate-one-partition-in-three-terminals) runs two local broker processes with separate persistent logs for one topic and one partition. An operator can [promote the follower](#change-the-leader) when the leader is lost. Automatic failover is future work.

## Build and test

From the repository root, use a C++20 compiler and CMake 3.20 or later. The standard library must provide `std::jthread`. On macOS, Apple Clang 21 works and Apple Clang 17 does not. These commands assume a single-configuration generator such as Unix Makefiles.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build
./build/fluxmq --version
ctest --test-dir build --output-on-failure
```

CMake reads CMakeLists.txt from the source directory selected by `-S` and writes generated files into the directory selected by `-B`. Rerun the build command after editing a source file. CTest runs the broker contract and CLI checks. When CMake finds Python 3.8 or later it also registers `tcp_protocol`, `replication`, `catch_up` and `failover`. These use the Python standard library, temporary directories and local TCP ports.

## Replicate one partition in three terminals

Run each command from the repository root. Use two fresh, separate directories for the first run. Reuse the same paths and roles on restart. Each process creates or opens `orders` with exactly one partition, ID 0. The leader can start while the follower is offline. It checks the follower before accepting each new message.

Start the follower in terminal 1.

```sh
./build/fluxmq serve 9101 --data-dir "$HOME/fluxmq-72-follower" --follower orders
```

Start the leader in terminal 2. The last argument is the follower's port.

```sh
./build/fluxmq serve 9100 --data-dir "$HOME/fluxmq-72-leader" --leader orders 9101
```

Wait for a listening message in each terminal. In terminal 3, send two orders to the leader and read them from the follower.

```sh
./build/fluxmq append 9100 orders Pizza
./build/fluxmq append 9100 orders Coffee
./build/fluxmq read 9101 orders 0
./build/fluxmq read 9101 orders 1
./build/fluxmq sync 9100 orders
```

Expect offsets `0` and `1`, then `record: Pizza`, `record: Coffee` and `synced, next offset: 2`. An append succeeds after both brokers sync the record at the same offset. Each read shows what the selected broker has locally. A follower can lag during an append. Group operations and their saved positions live on the leader only.

### Stop a broker and predict the result

1. Stop the leader with Ctrl+C in terminal 2. Run `./build/fluxmq read 9101 orders 0`. The follower still returns Pizza. Try `./build/fluxmq append 9101 orders Tea`. The follower rejects producer writes even when the leader is gone.
2. Restart the leader with its original command. Stop the follower in terminal 1. Try `./build/fluxmq append 9100 orders Tea`. The leader reports the missing follower before saving Tea. Run `./build/fluxmq read 9100 orders 2` and expect `caught up`.
3. Restart the follower with its original command. Run `./build/fluxmq sync 9100 orders`. If the next offset is still 2, append Tea to the leader. It should receive offset 2. Read that offset from the follower.
4. Stop both servers with Ctrl+C when finished. The two directories retain their logs.

**If an append says `stored on leader`, the local order already exists.** Run `sync` on the leader after restoring the follower. It checks the two histories and copies any missing records. Repeating `append` could create a duplicate. If the producer lost its entire reply, inspect the orders using a unique event ID. A successful `sync` alone cannot tell which request produced a record.

### Replace a lost follower

Suppose the follower's disk is gone and it returns with an empty directory. Continue with both servers running and three orders stored.

1. Stop the follower in terminal 1. Set its log aside with `mv "$HOME/fluxmq-72-follower" "$HOME/fluxmq-72-lost"`. Restart it with its original command, which creates a new, empty directory.
2. Run `./build/fluxmq read 9101 orders 0` and expect `caught up`. The new follower has no orders.
3. Run `./build/fluxmq append 9100 orders Burger`. The leader refuses with `follower is behind, record not stored`.
4. Run `./build/fluxmq sync 9100 orders` and expect `synced, next offset: 3`. A long history also prints lines such as `catching up, follower has 400 of 1000 records`.
5. Read offset 0 from port 9101 and expect Pizza. Append Burger to the leader again. It receives offset 3.

You can stop `sync` with Ctrl+C or lose either broker partway. Restart what stopped and run `sync` again. It continues from the last record the follower stored. New orders are refused until catch-up finishes, so a successful append always means that both brokers hold every order up to that offset. If `sync` reports `replica histories disagree`, neither log was changed. Inspect both before deciding which one to keep. See [follower catch-up](docs/ARCHITECTURE.md#follower-catch-up).

### Change the leader

Suppose the leader is lost and the follower must take over. Continue with four orders stored and both servers running.

1. Run `./build/fluxmq role 9101 orders`. Expect `follower, term 1, next offset 4, ready to promote`. A follower that is still catching up says `not ready to promote`.
2. Stop the leader in terminal 2. Run `./build/fluxmq promote 9101 orders 9100` and expect `promoted, leader in term 2`. The last argument is the port of its new follower.
3. Run `./build/fluxmq append 9101 orders Juice`. The new leader reports that its follower is unavailable, because an accepted order still needs two copies.
4. Restart the old leader in terminal 2 with its original command. It still believes it leads. Run `./build/fluxmq append 9100 orders Cake` and expect `a newer leader exists, this broker is now a follower`. Cake is not stored.
5. Run `./build/fluxmq append 9101 orders Juice` again. It receives offset 4. Read offset 4 from port 9100 and expect Juice.

From now on, start each broker with its new role. The old `--leader` command for the first directory is refused.

```sh
./build/fluxmq serve 9100 --data-dir "$HOME/fluxmq-72-leader" --follower orders
./build/fluxmq serve 9101 --data-dir "$HOME/fluxmq-72-follower" --leader orders 9100
```

To hand leadership back, run `./build/fluxmq promote 9100 orders 9101` while both are running. Consumer groups continue from their copied positions, though an order that was being processed can be delivered again. If `sync` reports `replica histories disagree`, the old leader holds an order that was never confirmed. Set its directory aside, start it empty as a follower and run `sync` on the new leader. See [changing the leader](docs/ARCHITECTURE.md#changing-the-leader).

Both processes run on IPv4 loopback on the same computer. Use trusted local clients and one designated leader. The peer protocol has no authentication. A machine or disk failure could take out both directories. See [replication and failure guarantees](docs/ARCHITECTURE.md#synchronous-replication) for the exact limits.

## Try the broker in two terminals

From the project root, start the server in terminal 1.

```sh
./build/fluxmq serve 9000
```

Wait for `Listening on 127.0.0.1:9000`. If the port is busy, use `serve 0` and substitute the printed port in the commands below.

In terminal 2, run these commands against a fresh server.

```sh
./build/fluxmq create 9000 orders
./build/fluxmq append 9000 orders placed
./build/fluxmq read 9000 orders 0
./build/fluxmq read 9000 orders 1
./build/fluxmq append 9000 orders shipped
./build/fluxmq read 9000 orders 1
./build/fluxmq read 9000 orders 0
```

Each client opens one connection and exits after one reply. With `read`, the caller keeps its own offset. Retrying offset 1 after the second append shows how a consumer resumes. Rereading offset 0 shows that another consumer can replay the first record.

The server listens on this computer only. Press Ctrl+C in terminal 1 to stop it. With `serve 9000`, stopping the process discards all topics and records.

## Recover a topic after a restart

In terminal 1, use a dedicated local directory. The server creates the directory if needed. Keep the same path for both runs.

```sh
./build/fluxmq serve 9000 --data-dir "$HOME/fluxmq-orders"
```

In terminal 2, create a topic and save an order. In a fresh directory the append returns offset 0.

```sh
./build/fluxmq create 9000 orders
./build/fluxmq append 9000 orders Pizza
```

Stop the server with Ctrl+C, restart it with the same `--data-dir` command in terminal 1, then run these commands in terminal 2.

```sh
./build/fluxmq read 9000 orders 0
./build/fluxmq append 9000 orders Burger
```

Expect `record: Pizza` and then `1`. Disk mode syncs each new topic and append before success. A second FluxMQ process trying to use the same directory fails at startup. If an append reply is lost, the record may already exist and retrying can create a duplicate.

During startup FluxMQ verifies the segment sequence and CRC-32 checksums, rebuilds per-partition indexes and removes an incomplete final record from the newest segment. A checksum mismatch stops startup. After a write or sync error, check the server's error message, resolve the storage issue and restart with the same directory before sending more writes. See [recovery and durability](docs/ARCHITECTURE.md#persistent-storage) for the failure cases.

## Share work through a consumer group

Use the running server and a fresh topic. With `--data-dir`, committed positions survive a restart.

```sh
./build/fluxmq create 9000 tickets
./build/fluxmq append 9000 tickets Pizza
./build/fluxmq append 9000 tickets Burger
./build/fluxmq poll 9000 tickets kitchen
```

The poll prints offset 0, a receipt number and `record: Pizza`. The kitchen has 60 seconds from delivery to finish the work and submit that receipt. A second kitchen poll on this partition returns `group busy` during that time. After processing, replace `RECEIPT` below with the printed number.

```sh
./build/fluxmq commit 9000 tickets kitchen 0 RECEIPT
./build/fluxmq position 9000 tickets kitchen
./build/fluxmq position 9000 tickets billing
./build/fluxmq poll 9000 tickets kitchen
```

The commit takes the **processed offset** (0). The kitchen's **next offset** is now 1, billing starts at 0 and the next kitchen poll returns Burger. The last poll reserves Burger. If you leave it uncommitted, another kitchen worker can get Burger after expiry or after a persistent broker restart.

Each group can have one active delivery per partition of each topic. Process first, then commit. If a commit reply is lost, retry the exact same offset and receipt on the same partition. The latest successful commit can be repeated safely. An expired or superseded receipt cannot advance the group. A crash after processing and before commit can repeat the work, so design consumers to handle duplicates. See [consumer groups](docs/ARCHITECTURE.md#consumer-groups).

## Let the drinks station finish first

Use a fresh topic on the running server. Each partition is an ordered list with its own offset 0. Put pizza tickets on partition 0 and drink tickets on partition 1.

```sh
./build/fluxmq create 9000 stations --partitions 2
./build/fluxmq partitions 9000 stations
./build/fluxmq append 9000 stations Pizza --partition 0
./build/fluxmq append 9000 stations Coffee --partition 1
./build/fluxmq append 9000 stations Tea --partition 1
./build/fluxmq poll 9000 stations kitchen --partition 0
./build/fluxmq poll 9000 stations kitchen --partition 1
```

The appends return `0`, `0` and `1`. Both polls succeed for the same kitchen group. They return Pizza and Coffee at offset 0 with different receipts. Leave Pizza in progress. Within 60 seconds, replace `COFFEE_RECEIPT` with **the second poll's receipt**.

```sh
./build/fluxmq commit 9000 stations kitchen 0 COFFEE_RECEIPT --partition 1
./build/fluxmq position 9000 stations kitchen --partition 0
./build/fluxmq position 9000 stations kitchen --partition 1
./build/fluxmq read 9000 stations 0 --partition 1
```

Kitchen positions are now `0` for pizza and `1` for drinks. The direct read still returns Coffee because a commit moves a group's bookmark without deleting the record.

With `--data-dir`, stop the server and restart it with the same directory. Try these three polls.

```sh
./build/fluxmq poll 9000 stations kitchen --partition 0
./build/fluxmq poll 9000 stations kitchen --partition 1
./build/fluxmq poll 9000 stations billing --partition 1
```

Expect Pizza again, then Tea, then Coffee. The kitchen finished Coffee before the restart. Billing has its own bookmark.

Choose 1 through 1,024 partitions at creation. The count stays fixed. Omit `--partitions` to create a single partition. Omitting `--partition` on append, read, poll, commit or position selects partition 0, even on a multi-partition topic. Clients choose which partitions to serve. To read every record, visit each partition. See [routing and ordering](docs/ARCHITECTURE.md#partitioning-and-ordering) before choosing a routing rule.

## Try two producers

With the server running, create a fresh topic and run two producers from the same shell.

```sh
./build/fluxmq create 9000 lunch
./build/fluxmq append 9000 lunch Pizza &
./build/fluxmq append 9000 lunch Burger &
wait
./build/fluxmq read 9000 lunch 0
./build/fluxmq read 9000 lunch 1
```

The two appends receive offsets 0 and 1 in either order. The reads show the order the broker stored them. Each connection gets one of four workers for its entire session. Up to eight accepted sockets can wait in a FIFO queue. When it fills, acceptance pauses and additional clients may wait in the operating system's TCP backlog or time out. These limits apply to connections. Both storage modes retain all records.

## Use the core

In a C++ target linked to `fluxmq_core`, a producer and consumer can share a broker in one process. This example keeps events for each numeric order ID together.

```cpp
#include "core/broker.hpp"
#include <iostream>

int main() {
    fluxmq::Broker broker;
    if (broker.create_topic("orders", 3)) {
        const unsigned order_id = 101;
        const auto partition = static_cast<fluxmq::PartitionId>(order_id % broker.partition_count("orders"));
        const auto offset = broker.append("orders", "101 placed", partition);
        if (auto message = broker.read("orders", offset, partition)) {
            std::cout << *message << '\n';
        }
    }
}
```

The [broker contract tests](tests/broker_test.cpp) demonstrate independent consumer offsets, replay, invalid requests and payload ownership.

See the [operations guide](docs/OPERATIONS.md), [benchmarks](docs/BENCHMARKS.md), [architecture](docs/ARCHITECTURE.md), [roadmap](docs/ROADMAP.md) and [progress log](docs/PROGRESS.md).
