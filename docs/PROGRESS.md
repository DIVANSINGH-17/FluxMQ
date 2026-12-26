# Progress

## 2026-12-22 — Phase 1

Initialized the C++20 executable, out-of-source CMake build and CTest checks. On ARM64 macOS, the Debug build succeeded with Apple Clang 21.0.0 and CMake 4.5.2. The executable printed FluxMQ 0.1.0. Both registered tests passed, covering version output and rejection of an unknown argument. Git 2.48.1 and the VS Code command-line launcher were available. Linux verification is pending.

At this milestone, the next design decision was topic ownership and append/read offset semantics.

## 2026-12-25 — Phase 2

Added the in-process C++20 broker core, explicit topic creation, topic-local offsets and non-destructive reads. Consumers manage their next offsets. The contract tests cover independent readers, topic isolation, invalid operations, empty and binary payloads, and ownership across broker destruction.

A clean Debug build with Apple Clang 21 on ARM64 macOS passed all three CTest entries (broker contract and two CLI checks).

## 2026-12-25 — Phase 3

Added a C++20 loopback TCP server and client commands for create, append and read. A single in-memory broker serves connections sequentially. A length-prefixed binary protocol preserves empty and binary records and distinguishes unknown topics, invalid offsets and caught-up readers.

All four CTest entries passed on ARM64 macOS with Apple Clang 21, including a separate Debug build with AddressSanitizer and UndefinedBehaviorSanitizer. The Python 3.12 integration test exercises real subprocesses, independently encoded frames, malformed and truncated input, large messages and a truncated reply. Linux verification is pending.

## 2026-12-26 — Phase 4

Reproduced the Phase 3 stall by withholding the last byte of a request. Added four reusable C++20 worker threads, a FIFO queue of eight waiting connections and one mutex per broker. A complete append now succeeds while an earlier connection waits for its final byte. Worker count and queue capacity are initial teaching defaults.

On ARM64 macOS, all four CTest entries passed with ThreadSanitizer, including nine TCP tests. The C++ test shares a broker across four producers. The network tests check 160 concurrent appends against their returned offsets, per-connection order, progress during a partial frame and recovery after saturation. A separate loopback check with 20 connected clients and four occupied workers observed 12 accepted client descriptors in the server. All 16 remaining clients received replies after the workers became available.

## 2026-12-26 — Phase 5

Added optional disk storage with `serve PORT --data-dir DIR`. One segmented log holds topic creation and append records. The broker syncs records before acknowledgement and rebuilds per-topic offset indexes on restart. Checksums protect headers and bodies. Recovery truncates incomplete tails only in the newest segment. A write failure blocks further writes until restart. The original in-memory command remains available.

On ARM64 macOS, both Debug and AddressSanitizer/UndefinedBehaviorSanitizer builds passed four CTest entries, including 14 integration cases. Tests covered forced process termination, the single-writer lock, binary and empty messages, segment rollover, corruption, interrupted tails and write failure. A separate loopback run recovered all 160 payloads from eight concurrent producers at their acknowledged offsets after SIGKILL. The next append returned 160.

## 2026-12-26 — Phase 6

Added `poll`, `commit` and `position` for named consumer groups. Each group has its own next offset per topic, with one outstanding delivery and a 60-second lease. Processing before commit permits at-least-once delivery with retries. Repeating the latest successful commit returns the saved position. Persistent mode syncs committed positions in the segmented log and recovers them before listening.

All four CTest entries passed three times on ARM64 macOS and also passed with AddressSanitizer and UndefinedBehaviorSanitizer. The 17 integration cases and the core tests exercise competing pollers, independent groups, lease expiry, receipt validation, retries, interrupted commits, failed storage and process restart. In a separate 1,000-order run, the kitchen committed offsets 0 through 699 and left 700 in progress. After SIGKILL and restart the kitchen received order 701 at offset 700 with a new receipt. Billing received order 1 at offset 0.

## 2026-12-26 — Phase 7.1

Added fixed local partitions in the C++ core, CLI, binary protocol and segmented log. Each partition owns its offset index, group positions and leases. Clients select a partition explicitly, with partition 0 as the default. Topic creation accepts 1 through 1,024 partitions. The new `partitions` command returns the count. The [ordering and failure guarantees](ARCHITECTURE.md#partitioning-and-ordering) apply to a single broker with one shared mutex and one local log.

On ARM64 macOS with Apple Clang 21, all four CTest entries passed three times in Debug and once under AddressSanitizer and UndefinedBehaviorSanitizer. The 23 integration cases include six concurrent producers writing 48 records to three partitions. After SIGKILL and restart the test read back the expected payload at every offset from 0 through 15 in each partition. It also checks invalid counts and IDs, malformed frames, binary records and impossible histories with valid checksums.

In a separate CLI experiment the Phase 6 executable saved Pizza and Coffee and committed Pizza. The new executable resumed at Coffee on partition 0. In the same directory a new two-partition topic had Pizza pending and Coffee committed. After another forced restart, the kitchen received Pizza again on partition 0 and Tea on partition 1. Billing received Coffee on partition 1.

## 2026-12-26 — Phase 7.2

Added optional synchronous replication of one named topic's partition 0 between two persistent loopback broker processes. Only the leader accepts producer appends. A successful append requires both local storage writes and a matching follower confirmation. Reads reflect each broker's local state. Consumer groups remain on the leader. The new `sync` command compares the two histories and can repair a single missing final record. See [replication and failure behavior](ARCHITECTURE.md#synchronous-replication).

On ARM64 macOS with Apple Clang 21, all five CTest entries passed three times in Debug, once with AddressSanitizer and UndefinedBehaviorSanitizer, and once with ThreadSanitizer. The 23 existing network cases and 12 new replication cases cover concurrent producers, the maximum frame, role restrictions, disconnected and silent peers, interrupted copies, lost or incorrect confirmations, conflicting histories and a follower storage failure. The replication tests use two separate broker processes and temporary directories. A controlled TCP relay interrupts the copy before or after the follower stores it. Both cases recover one Pizza at offset 0 followed by Tea at offset 1.

In a separate CLI walkthrough, the follower served an acknowledged Pizza with the leader stopped. The leader rejected Tea with the follower offline. After reconnection, Tea received offset 2. Both processes restarted and returned Pizza, Coffee and Tea at offsets 0, 1 and 2.

## 2026-12-26 — Phase 7.3

Extended `sync` to recover a follower that is any number of records behind, including one with an empty replacement directory. Each broker now keeps the running history checksum after every record, so the leader can check the follower's position at any earlier offset before copying. One request copies for about 500 ms and the CLI repeats it until both brokers match. Interrupted catch-up resumes from the follower's own log. Appends are refused with a new status 15 until the follower is level. See [follower catch-up](ARCHITECTURE.md#follower-catch-up).

On ARM64 macOS with Apple Clang 21, all six CTest entries passed three times in Debug. The broker contract and all 49 integration cases (23 network, 12 replication, 14 catch-up) also passed once under AddressSanitizer with UndefinedBehaviorSanitizer and once under ThreadSanitizer. The catch-up cases cover a lost follower directory, a 400-record prefix extended to 1,000, five kinds of incompatible history, a cut link before and after the follower's write, either broker killed partway, a wrong confirmation, a follower storage failure, delayed duplicates and producers competing with two `sync` callers.

ThreadSanitizer first reported a race inside libc++'s `std::cerr` when several workers logged rejected appends together. Server errors now go through one locked function. Deliberately breaking seven replication rules one at a time showed that no test noticed a missing rollback after a failed disk write. Two cases now cover it, and all seven broken versions fail the suite.

In a separate CLI walkthrough the leader stored 1,000 orders, then the follower was killed and its directory deleted. The empty follower returned `caught up`, the leader refused a new order, and one `sync` copied all 1,000 records. The next order received offset 1000. After the leader was also killed and restarted, both log files were byte-identical.

Running many suites at once exhausted this machine's 16,384 temporary client ports, because every request opens its own connection. Connection reuse is a candidate for Phase 8.

## 2026-12-26 — Phase 7.4

Added operator promotion. `promote` turns a follower into the leader of a new, higher term, and `role` reports a broker's role, term, next offset and readiness. Every peer request carries a term, and a broker refuses anything from an older one, so a returning old leader cannot confirm a record and steps down. Terms and roles are saved in `replica.state` through an atomic file replacement. A follower that may lack confirmed records cannot be promoted. See [changing the leader](ARCHITECTURE.md#changing-the-leader).

On ARM64 macOS with Apple Clang 21, all seven CTest entries passed three times in Debug. The broker contract and all 64 integration cases (23 network, 12 replication, 14 catch-up, 15 failover) also passed once under AddressSanitizer with UndefinedBehaviorSanitizer and once under ThreadSanitizer, with no reports. The failover cases cover a killed leader that returns, planned handover in both directions, half-copied followers, a leader with a lost disk, an unconfirmed last record, promotion in the middle of an append, delayed frames from an old term, two promotions from the same term, unsaved and damaged state files, and three producers writing to both brokers during repeated handovers.

In four measured runs of that last case, leadership moved six times and 323 to 330 records were confirmed. Every confirmed offset was unique and held the expected record on the final leader. Fifteen safety rules were broken one at a time. The first run missed one, the second role check for an append that was already waiting when its broker was demoted. A new case covers it, and all fifteen broken versions now fail.

In a separate CLI walkthrough the leader was killed after four orders and the follower promoted. The old leader restarted with its original command, was refused, and stepped down. After a handover back, both log files were byte-identical.

## 2026-12-26 — Phases 7.5 and 7.6

The leader now copies each consumer group's position and latest receipt to the follower, and `sync` repairs any that were missed. The follower checks its history before accepting a position, and positions only move forward. A failed copy does not fail the commit, since the only effect is a repeated delivery. Automatic election was considered and declined for two brokers. The guarantees for each kind of failure are documented in [the architecture](ARCHITECTURE.md#guarantees-during-failures).

In a CLI walkthrough, a kitchen group finished Pizza, the leader was killed and the follower promoted. The group's next poll on the new leader returned Tea.

## 2026-12-26 — Phase 8

Added a load generator and a set of repeatable workloads. The baseline showed that sustained replicated appends failed after several thousand records, because every append opened two peer connections and used up the local ports. Reusing one connection fixed this. A table-based CRC, one send per frame and an open read segment also helped. Disk reads of 100-byte records with one client rose from 17,873 to 51,012 per second. Replicated appends rose from 4,318 to 7,013 per second. Plain disk appends of small records barely changed, because the disk sync dominates. Conditions and all results are in [benchmarks](BENCHMARKS.md).

## 2026-12-26 — Phase 9

Added a clean stop on SIGTERM and SIGINT, a Dockerfile, a compose file, a GitHub Actions workflow and an [operations guide](OPERATIONS.md).

On ARM64 macOS with Apple Clang 21, all seven CTest entries passed three times in Debug. Under AddressSanitizer with UndefinedBehaviorSanitizer and under ThreadSanitizer, the broker contract and 72 integration cases passed once each with no reports. Two more cases were added afterwards, giving 74 (24 network, 14 replication, 14 catch-up, 22 failover). Twelve rules from Phases 7.5 and 8 were broken one at a time. Three were missed at first and led to added or extended cases, and all twelve are now caught.

**Linux is not verified.** The first image build filled the development machine's disk while installing the compiler, before any FluxMQ code was compiled. The workflow has not run, because nothing has been pushed. Physical power loss and independent machine failures also remain outside the verified scope.

## 2026-12-26 — Linux verification in Docker

The image build now completes, and all seven CTest entries passed once on ARM64 Alpine 3.22 in a Release build with warnings as errors. The test entries ran in separate containers. The earlier failure left a cached Alpine image that could not run (`exec format error`). Removing that cache entry fixed it, with no change to FluxMQ.

In the compose setup, a record appended to the leader was read from the follower. After `docker compose down` and `up`, both brokers still returned it and accepted a new one. The GitHub Actions workflow, x86-64 Linux and sanitizer builds on Linux have not run yet.

## 2026-12-26 — First GitHub Actions run

Five of six jobs passed: Ubuntu 24.04 with GCC, with Clang, with AddressSanitizer and UndefinedBehaviorSanitizer, with ThreadSanitizer, and the Docker build. The macOS job failed to compile because Apple Clang 17 on the `macos-15` runner does not provide `std::jthread` or `std::stop_token`. The job now uses `macos-26`, which has Apple Clang 21 like the development machine. With that change all six jobs passed, which completes Phase 9.
