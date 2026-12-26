# Roadmap

1. Configure a portable C++20 build and exercise it with a CLI smoke test.
2. Implement in-memory topics, append-only messages, producer and consumer operations, and offsets.
3. Expose operations over TCP with a framed binary protocol.
4. Add concurrent request handling, bounded queues and backpressure.
5. Persist segmented logs with checksums and crash recovery.
6. Add consumer groups, committed offsets and at-least-once delivery.
7. Partition and replicate across nodes. Document consistency guarantees and failure behavior.
8. Benchmark representative workloads and optimize measured bottlenecks.
9. Expand test coverage, validate Linux compatibility and add Docker, CI and operational documentation.

Phases 1 through 8 are complete on ARM64 macOS. Phase 9 is complete except for a passing macOS job in GitHub Actions. The build and tests also pass on Linux.

## Phase 7 milestones

- **7.1 complete** — Local partitions with fixed counts, explicit routing, per-partition ordering, independent consumer progress and restart recovery. See [the current guarantees](ARCHITECTURE.md#partitioning-and-ordering).
- **7.2 complete** — Synchronous replication of one partition between two persistent loopback brokers with fixed roles. Local reads, explicit uncertainty after a lost confirmation and manual repair of one missing last record. See [the replication contract](ARCHITECTURE.md#synchronous-replication).
- **7.3 complete** — Catch-up for a follower that is any number of records behind, including an empty replacement. Verified common history, resumable after interruption, with writes refused until both brokers match. See [follower catch-up](ARCHITECTURE.md#follower-catch-up).
- **7.4 complete** — Operator promotion of a follower that holds every confirmed record. Saved term numbers stop a returning old leader from accepting writes. See [changing the leader](ARCHITECTURE.md#changing-the-leader).
- **7.5 complete** — Consumer group positions copied to the follower, so groups resume close to where they stopped after a change of leader. See [group positions](ARCHITECTURE.md#group-positions).
- **7.6 complete** — Guarantees documented for each failure. Automatic election was considered and declined for two brokers. See [guarantees](ARCHITECTURE.md#guarantees-during-failures) and [the decision](ARCHITECTURE.md#why-election-is-manual).

## Phase 8

Complete. A load generator and repeatable workloads, with four measured optimizations. See [benchmarks](BENCHMARKS.md).

## Phase 9

- **Complete** — Clean stop on SIGTERM, wider test coverage and an [operations guide](OPERATIONS.md).
- **Complete** — Dockerfile and `compose.yaml`, with the build and all tests passing on ARM64 Alpine Linux.
- **Complete** — GitHub Actions jobs for Ubuntu with GCC, Clang and sanitizers, and for the Docker image.
- **Open** — Confirm the macOS job on the `macos-26` runner. The first run used `macos-15`, whose standard library lacks `std::jthread`.

## Possible later work

- Sync several waiting appends together. The disk sync is now the main cost of concurrent writes.
- Three brokers with majority election.
- Remote addresses, which also need authentication and encryption.

Test and document each milestone as it lands.
