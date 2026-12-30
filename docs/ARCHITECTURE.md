# Architecture

## In-process core

The fluxmq_core static library contains the broker in src/core/ and the segmented log in src/storage/. The CLI in src/main.cpp selects server or client mode and handles arguments. tests/broker_test.cpp links the core directly and plays both producer and consumer roles.

A Broker owns a hash map keyed by nonempty, case-sensitive topic names. Each topic owns a vector indexed by partition ID. Each partition owns a vector indexed by offset and its own group map. In-memory mode holds owned strings. Persistent mode holds disk locations. Empty payloads and embedded zero bytes are valid. For a selected partition with N records, operations follow this contract.

| Operation | Result |
|---|---|
| Create a new topic | Returns true and starts one empty log per partition. The default count is 1. |
| Create an existing topic | Returns false for the same count. A different valid count throws PartitionCountMismatch. Both preserve existing state. |
| Create with an empty name or count outside 1 through 1,024 | Throws std::invalid_argument. |
| Query partition_count | Returns the fixed number of partitions in the topic. |
| Select an ID outside 0 through count minus 1 | Throws InvalidPartition. No implicit creation or fallback. |
| Append | Stores the payload and returns the partition's previous size N as the new offset. |
| Read an offset below N | Returns an owned payload copy. |
| Read offset N | Returns std::nullopt. A later append makes this offset readable. |
| Read an offset above N | Throws InvalidOffset, derived from std::out_of_range. |
| Look up an unknown topic | Throws std::out_of_range. |

Direct reads leave the log intact and the caller controls the offset. The final argument of append, read, poll, commit and position is a partition ID, defaulting to 0.

## Partitioning and ordering

A record's address is **(topic, partition, offset)**. Offsets are unsigned 64-bit integers. They start at zero independently for each partition. The same consumer group can have different next offsets on two partitions.

```text
Topic "stations"          Offset 0     Offset 1      Kitchen next     Billing next
  partition 0               Pizza        —                0                0
  partition 1               Coffee       Tea              1                0
```

Here the kitchen has committed Coffee. Pizza can still be in progress. The kitchen can take Tea next on partition 1. A consumer scanning only partition 0 will never see a drink.

### Choosing a partition

Producers supply an explicit ID. A ticket dispatcher can separate food from drinks. For a stream of changes to orders, a better rule is to send every event for one order to the same partition. For example, if each producer uses `order_id % 3`, then order 101 always goes to partition 2. Wait for the placed append to succeed before submitting the paid event if that ordering matters. Concurrent writes for one order can reach the broker in either order.

Round-robin routing spreads successive messages across partitions but can split one order's history. Explicit routing lets the producer choose which relationships matter. The tradeoff is that clients must agree on the rule, and an especially busy key can overload its partition. There is no automatic distribution of messages or assignment of workers.

The count stays fixed because changing the divisor can move a key. For example, `101 % 4` is 1, leaving older events in partition 2. The limit of 1,024 bounds the number of record vectors and group maps allocated eagerly by one create request. It is a project default, with no benchmark claim. The number of topics and total stored bytes remain unbounded.

### Single-broker consistency

This table describes the default standalone mode. The optional two-process mode adds the [replication contract](#synchronous-replication).

| Scope | Guarantee and limit |
|---|---|
| One partition | Successful appends receive consecutive offsets in broker insertion order. A read started after a successful append can retrieve that record while the broker and its data are available. |
| Across partitions | There is no topic-wide consumer offset or guaranteed processing order. Multiple reads or commits are separate operations with no atomic snapshot or transaction across partitions. |
| One group | At most one live lease per partition. Workers can process different partitions concurrently. The broker checks each commit against the group and partition that issued the receipt. |
| Broker and disk | One process, one mutex and one local copy. A slow sync can delay all partitions. A crash stops service until restart. Losing the data directory loses every partition. There are no replicas or automatic failover. |

## Synchronous replication

Replication mode uses two processes, each with its own broker, worker pool and persistent data directory. Both bind to IPv4 loopback. Start them with `--leader TOPIC FOLLOWER_PORT` and `--follower TOPIC` as shown in the [walkthrough](../README.md#replicate-one-partition-in-three-terminals). The command line requests a role and gives the leader its peer's port. The directory remembers the current role and term, so a flag cannot undo a [change of leader](#changing-the-leader).

Both processes create or reopen a single named topic with partition 0. An existing topic with more than one partition fails startup. Other topics are inaccessible in this mode. The process may start and serve local reads without its peer. Each leader append checks the follower.

### The two order books

Imagine two cashiers keeping numbered order books. A customer receiving ticket 2 should be able to look up the same order on page 2 of either book. The follower never chooses a new number for a producer. It checks that its next free page agrees with the number supplied by the leader.

```text
Producer                Leader                          Follower
   | append Pizza          |                                |
   |---------------------->| probe existing history         |
   |                       |------------------------------->|
   |                       |<------------------- next 0, CRC 0
   |                       | append Pizza at 0 and fsync    |
   |                       | copy (next 0, CRC 0, Pizza)    |
   |                       |------------------------------->|
   |                       |                  append at 0 and fsync
   |                       |<------------------- next 1, new CRC
   |                       | validate both fields           |
   |<---- success, offset 0|                                |
```

The **assigned offset** is the page just filled. The **next offset** is the next free page. With one record, these are 0 and 1 respectively. A successful producer response means both brokers completed their local durable append for the same record and offset under the stated assumptions. Sending a TCP frame alone gives no such guarantee.

Each write costs a probe, two serial local storage operations and a copy exchange. The leader keeps one TCP connection to its follower and reuses it. The follower closes it after ten idle seconds, so a probe or group copy that fails on a reused connection is retried once on a new one. A failed record copy is not retried but reported as uncertain. Any failure discards the connection, because a late reply could otherwise be mistaken for the answer to the next request. While open, the connection occupies one of the follower's four workers. A background copier could shorten the producer's wait but would permit a success response while the follower still lacked the order. See [measured results](BENCHMARKS.md).

### Comparing histories

`ReplicaPosition` in `src/net/replication.hpp` holds the next offset and a running IEEE CRC-32. Start with `(0, 0)`. For each record, extend the CRC over its four-byte big-endian payload length and then the payload bytes. Lengths matter because `["A", "BC"]` and `["AB", "C"]` have the same concatenated bytes. Neither group commits nor physical file layout participates in this comparison.

After normal FMQ1 recovery, each process reads its records in offset order and rebuilds the running checksum after every record. This adds a second pass over the selected payloads at startup. Keeping one checksum per record costs four bytes each, about 4 MB for a million records, and lets a broker check any earlier position without rereading its log. No additional checkpoint files are needed. A matching count and CRC is evidence of the same history under the trusted local model. CRC collisions are possible. These checks do not authenticate a peer or detect external changes to the files after the positions were built.

The follower accepts a copy at its current position. An exact repeat of the most recent copy must match the preceding position and the stored payload bytes. It returns the same confirmation without appending again. Older, conflicting or out-of-order copies fail. Two identical **producer** appends are still two different orders with consecutive offsets.

### Visibility and failure behavior

Reads use the selected process's local log. Once a producer receives success, either intact broker can serve that record, even if the other process stops. During an append, a reader can see the leader's local write before the follower receives it. A follower can return `caught up` while the leader has another record. Reads and leader group polls may expose a record whose producer never received success. There is no shared commit boundary or atomic two-node visibility.

Only the leader supports `poll`, `commit` and `position`. Each commit is saved on the leader and then [copied to the follower](#group-positions). A consumer commit and a replication confirmation have different meanings.

| Event | What is known | Action |
|---|---|---|
| Follower offline or invalid probe reply | The leader rejects this append before writing it. | Restore the peer. Retry the request if the producer received this explicit rejection. |
| Follower holds an exact but shorter copy | The leader rejects the append before writing it, with status 15. | Run `sync`, then retry the append. |
| Existing histories differ, or the follower is ahead | The leader refuses appends and `sync` with status 13. Neither log changes. | Inspect both logs. |
| Catch-up interrupted | The follower keeps every record it stored, in order and without gaps. Appends are still rejected. | Run `sync` again. It resumes from the follower's own position. |
| Leader storage error | A partial or complete local write may exist. No copy is sent after a failed local append. | Resolve the storage error, restart, inspect the log and run `sync`. |
| Copy interrupted, follower storage error, or confirmation missing or invalid | The leader stored the record. The follower may have it. The producer receives status 14 if its connection is intact. | Resolve any disk fault. Run `sync` on the leader. A fresh append could duplicate the message. |
| Leader dies or producer loses its reply | Neither, one or both logs may contain the order. | Restart it, or promote a ready follower. Check the event ID and histories. `sync` cannot deduplicate producer retries. |
| Leader unavailable | The follower continues local reads and rejects producer and group commands. | Restart the original leader, or [promote](#changing-the-leader) a ready follower. |
| Old leader returns after a promotion | Its first append or `sync` is refused with status 16. It saves the new term and becomes a follower. | Send requests to the new leader and run `sync` there. |
| Successful producer reply followed by a process crash | Both processes had synced the message. The surviving copy remains readable. | Restore the stopped process using its intact directory. |

### Follower catch-up

A follower can be many records behind, for example after its directory is replaced. `sync` brings it level with the leader.

1. The leader probes the follower for its next offset and history CRC.
2. If both positions are equal, there is nothing to copy. If the follower has fewer records, the leader compares the follower's CRC with its own CRC at that same offset. A match means the follower holds a clean prefix of the leader's history. A mismatch, or a follower with more records, is a conflict and nothing is written.
3. The leader reads each missing record from its log and sends it using the same copy request as an append. The follower validates the position, syncs the record and confirms. The leader checks each confirmation before sending the next record.
4. When both positions match, producers can append again.

```text
Leader    1000 records   CRC after 400 records = X
Follower   400 records   CRC after 400 records = X   prefix agrees, send 400 through 999
Follower   400 records   CRC after 400 records = Y   conflict, send nothing
```

The follower's own log is the only record of progress. No catch-up state is saved elsewhere, so a first attempt, a retry and a run after a crash all follow the same path. If a confirmation was lost, the next probe shows that the record arrived. A delayed duplicate of the last record is confirmed without being stored twice, and any older duplicate is refused.

**Bounded steps.** One `sync` request copies records for about 500 ms over a single connection, and always at least one record if any are missing. Its reply holds the follower's and the leader's next offsets. The CLI repeats the request until they agree and prints progress after each unfinished step. This keeps each request below the client's 10-second timeout when the follower responds normally, and releases the replication mutex between steps.

**The write gate.** Appends are rejected during the whole catch-up, including between steps, because each append first requires equal positions. This preserves the meaning of a successful append: both brokers have every record up to that offset. The cost is that writes wait for recovery. The alternative is to accept writes on one copy while the follower catches up, as systems with an in-sync replica set can do. That keeps producers running but weakens the guarantee until the copy finishes. Local reads continue on both brokers throughout.

An operator starts catch-up explicitly. There is no background copier, automatic truncation or merging of different histories. Copying records one at a time keeps every step checkable, at the cost of one exchange and one follower sync per record.

### Changing the leader

An operator runs `promote` on the follower when the leader is lost or needs maintenance. Two dangers follow. The new leader might lack confirmed records, and the old one might return and keep accepting writes. Two leaders giving different records the same offset is called split brain.

**Terms.** A term is a number that grows with every promotion. The first leader starts in term 1. `promote` saves the next term on disk before replying. Every probe and copy carries its sender's term, and the receiver compares it with its own.

| Sender's term | Receiver's response |
|---|---|
| Lower | Refuse with status 16 and the current term. The sender saves that term and becomes a follower. |
| Equal | Proceed if the receiver is a follower. Two leaders of one term refuse each other. |
| Higher | Save the new term, become a follower if needed, then process the request. |

```text
Aman (leader, term 1)                 Rahul (follower, term 1)
   X stops                                |  promote: term 2 saved, now leader
   | returns, still believes term 1       |
   |-- probe, term 1 -------------------->|
   |<------------- refused, term is 2 ----|
   |  saves term 2, becomes a follower    |
```

This works as a fence because a leader needs its follower's confirmation before each append succeeds. After a promotion is on disk, the promoted broker never confirms an older term, so the old leader cannot report success. It learns about the change at its first append or `sync`, or when the new leader contacts it. Until then its local reads and group operations continue and can be outdated. An append that was already waiting for the replication mutex checks the role again before doing anything.

**Who can be promoted.** A follower is *ready* when its last probe showed that the leader's whole history is part of its own. It stays ready while it confirms each new copy. A new or half-copied follower is *behind* and cannot be promoted, including after a restart. `sync` ends with one extra probe so that a follower that has just caught up becomes ready. Comparing whole histories also covers a leader that returns with an empty disk. It cannot disqualify the follower holding the only full copy. A leader restarted with `--follower` is ready, because it holds everything it confirmed.

**After a promotion.** Success still means two stored copies. The new leader refuses appends until its follower is reachable and level. The alternative is to accept writes with one copy, which restores service sooner but lets a second failure lose confirmed records. The old leader may hold one last record that was never confirmed and that the new leader lacks. Their histories then differ, and `sync` reports a conflict. Set the old directory aside, start an empty follower and run `sync`. Automatic truncation, as used by Raft, would avoid this step but requires deleting records from an append-only log.

**Saved state.** `replica.state` sits beside the segments and holds the magic `FMR1`, an eight-byte term, a one-byte role, the topic and a CRC-32 of all of these. An update writes a temporary file, syncs it, renames it over the old one and syncs the directory, so a crash leaves either the old or the new state. The change takes effect in memory only after that succeeds. A damaged file stops startup because guessing a lower term could let an old leader back in. A separate file keeps the record log limited to topic data. A steady stream of appends changes no state and writes nothing here. A directory with this file refuses to start without replication flags, since writing alone would bypass the fence.

**Limits.**

- A person decides. With two brokers, neither can tell a stopped peer from a broken connection, so automatic election needs a majority of at least three. See [the decision](#why-election-is-manual).
- A broker knows only what its last leader told it. If a leader moved to another follower, the earlier one still considers itself ready. Promote only the broker currently paired with the leader.
- Two brokers promoted from the same term refuse each other and neither accepts writes. Promote one of them again.
- Leases on deliveries in progress are not copied. After a change of leader, an order being processed can be delivered again. The same applies to a commit made while the follower was unreachable.

### Group positions

A commit is saved on the leader first. The leader then sends the group's next offset, its receipt and the history checksum up to that offset. The follower accepts only if its own history matches, so a group can never move past records the follower lacks. Positions only move forward. The copied receipt lets a worker repeat its latest commit on a new leader after losing the reply.

A failed copy is logged and the commit still succeeds. The group's next commit carries the newer position, and `sync` sends every group's position after the records. Requiring the follower for each commit would stop all consumers during a follower outage. The chosen cost is small, since a missing position only repeats deliveries, which consumers must already handle. If the follower reports a newer leader, the commit fails with status 16.

Copying positions is part of the same bounded `sync` step. An unfinished step returns the last copied group name, and the CLI sends it back to continue from there. No cursor is saved on either broker. The leader's commits hold the replication mutex during the copy, so a commit can wait for an append or for the two-second peer timeout.

### Guarantees during failures

| Failure | Confirmed records | Writes | Reads |
|---|---|---|---|
| Follower stops | Safe on the leader | Refused until it returns and is level | Leader |
| Leader stops | Safe on the follower | Refused until an operator promotes the follower and it has a follower of its own | Follower |
| Connection between them breaks | Safe on both | Refused by the leader. If the follower is promoted, the old leader can never confirm again | Both, possibly outdated on the old leader |
| One disk is lost | Safe on the other broker if it was level | Refused until `sync` rebuilds the second copy | Surviving broker |
| Second failure before the second copy is rebuilt | Can be lost | Refused | Whatever survives |
| Both processes stop | Safe on both disks | Refused until both restart | None until a restart |

In terms of the CAP theorem, a broken connection makes FluxMQ give up writes and keep one consistent history. Reads are local and can be outdated on a follower or an unaware old leader. Records are delivered at least once. An append without a clear reply can have been stored, so producers should attach a unique ID.

### Why election is manual

Automatic election was considered for Phase 7 and rejected for the two-broker design. A broker that hears nothing cannot tell whether its peer stopped or the connection broke. If each side promoted itself after a timeout, both would lead. Terms would still prevent two conflicting confirmations, but leadership could bounce between them with no gain, since neither accepts writes without the other. Restoring writes after a failure needs a third broker, so that two can form a majority. That means a consensus protocol such as Raft with elections, votes and automatic log repair, which is a separate project. The saved terms are a building block for it.

### Assumptions and synchronization

One leader and one trusted follower are assumed, both chosen by an operator. Client and peer frames use the same local port. Any local program able to send peer frames could act as a writer to a follower. There is no authentication or automatic leader election. Terms protect against an outdated leader, not a malicious one. Two directories on one machine share hardware and power risks. The tested failure model covers process termination, interrupted connections and local I/O errors.

The server owns an optional `Replication` object borrowing its broker. Workers join before either is destroyed. A dedicated mutex covers one whole leader append, or one catch-up step, including its peer exchanges. The follower uses its own mutex to make position validation and insertion indivisible relative to other peer operations. The same mutex guards the term, the role and the follower port. The role is also atomic so that request dispatch can read it without waiting for a peer. `append` and `sync` check it again under the mutex, where it cannot change. Both sides acquire the replication mutex before entering local broker operations. The broker mutex is released before peer I/O. Reads, polls and positions use only the local broker mutex.

The mutex also guards the open peer connection. An outgoing peer exchange uses two-second send and receive timeouts per blocking call. This is not a deadline for the entire operation. A slow peer can delay other producers waiting for the replication mutex. If they occupy all four workers, even reads can wait in the queue. At most one outgoing replication connection per leader is active at a time.

## Consumer groups

Group state is scoped to **(topic, partition, group)**. It begins at offset 0 and is created implicitly when the group first polls an available record there. Group names are case-sensitive byte strings of length 1 through 65,535. Membership is by group name. Any worker can poll for a group on a chosen partition. Other groups can process the same record independently.

| Operation | Effect |
|---|---|
| Position | Return the next uncommitted offset, including while a delivery is active. |
| Poll | Return caught up at the end, busy during a live lease, otherwise deliver the next offset, a receipt and an owned payload. |
| Commit | Validate the processed offset and live receipt, then advance exactly one record. Return the new position. |
| Duplicate of the latest commit | Return the saved position without writing another entry or releasing a newer lease. |

A poll starts a 60-second lease on the broker's monotonic clock. The lease spans TCP connections. Expiration is checked on poll and commit. A replacement poll issues a fresh receipt for the same offset. Receipts use a 64-bit counter with a randomized starting point per broker process. They identify attempts within this local trusted-client model. Across restarts, accidental reuse is possible but unlikely.

The broker mutex covers checking the group state, reading a record and assigning its lease. Commit validation and persistence run under the same mutex. The worker releases the lock before sending a reply. Consumers perform work outside the broker. A lease can expire while the original worker is still processing, so more than one attempt may have external effects.

### At-least-once delivery

Consumers must keep polling each relevant partition and commit only after successful processing. The broker keeps offering an uncommitted record after lease expiry while the log is available. A slow or failing record can hold up later work for that group on the same partition. Repeating the same business action must be safe, for example by recording a unique event ID alongside its result in a single database transaction.

In disk mode, only committed progress survives a restart. A lost poll reply leaves an uncommitted delivery eligible for retry after expiry. A crash during processing permits immediate redelivery when the broker restarts. A crash during commit can recover either the old position or a complete new commit. Retry the latest commit with the same receipt or inspect the current position. A retry from an older completed offset fails once the group moves further ahead. Memory mode loses both records and progress on restart.

## Persistent storage

`serve PORT` creates a fresh in-memory broker. With `--data-dir DIR`, FluxMQ locks the directory using an exclusive nonblocking advisory lock, recovers the log and then listens for clients. Each process needs its own dedicated local data directory. The lock coordinates FluxMQ instances. Files in the directory must be managed as a set.

All partitions of all topics share a sequence of append-only files. A partition determines message order and consumer progress. A segment is a physical file that can contain interleaved entries for many partitions. Each filename has 20 decimal digits followed by `.fmq`. The number is the sum of byte lengths of the preceding segments, starting at zero. Sorting these names gives the replay order. A record that would exceed the 2 MiB segment limit starts a new segment. Each record fits in one file. Topic names appear only inside records.

### FMQ1 record format

The 16-byte header uses big-endian integers. The checksums use IEEE CRC-32.

| Byte position | Length | Field |
|---|---|---|
| 0 | 4 | ASCII magic and version `FMQ1` |
| 4 | 4 | Body length including topic metadata, 4 bytes through 1 MiB |
| 8 | 4 | CRC-32 of the body |
| 12 | 4 | CRC-32 of the preceding 12 header bytes |
| 16 | Variable | Operation byte, two-byte topic length, topic bytes, optional two-byte partition field and operation data |

Kind 1 creates a topic and carries zero payload bytes. Kind 2 appends a record, including a possible empty payload. A create record preserves the partition count even when some or all partitions have received zero messages.

Kind 3 stores a group commit after the same topic prefix. Its data contains a two-byte group length, the group bytes, the eight-byte next offset and the eight-byte receipt of the processed record. It uses the same checksums, segment rotation, sync and tail recovery as other records. A commit consumes disk space but never occupies a partition offset.

Kind 4 has the same layout and stores a position copied from a leader. Unlike kind 3, it may advance a group by more than one record. Versions before Phase 7.5 cannot open a log containing it.

The writer sets bit `0x40` of the kind byte when the partition field is present. Kind `0x41` carries the count. Kinds `0x42` and `0x43` carry the partition ID for an append and a commit respectively. The field follows the topic bytes and is covered by the body checksum. Absent fields mean count 1 or ID 0. Phase 5 and 6 logs load unchanged. Older binaries cannot replay logs containing the new kinds.

For example, creating `orders` with a single partition consumes 16 + 3 + 6 = 25 bytes. Appending `Pizza` consumes 16 + 3 + 6 + 5 = 30 more. Its partition offset is 0, its header starts at byte 25 and its body starts at byte 41 in the first segment.

The broker reserves a vector slot under its mutex, writes the complete record and calls `fsync` on the segment. The first write to a segment also syncs the directory. A successful append publishes the segment base, body position, length and checksum in the reserved slot. A read uses `pread` at that position and verifies the body before returning the payload. The most recently read segment stays open for the next read. Each write reopens its segment and checks the size, which detects a file that was moved or replaced. All disk I/O runs under the broker lock for simple ordering. A slow sync can delay unrelated topics.

### Restart and failure semantics

Recovery scans records in segment order. Creates rebuild the declared number of empty partitions. Each append adds one location to the selected partition's vector. Each commit advances its group's next offset by exactly one and must refer to an earlier record in that partition. Recovery also restores the last successful receipt for retries. An impossible count, partition ID or commit stops startup even if the checksums match. The next producer offset is the resulting vector length in each partition. Startup work grows with total bytes on disk. Index memory grows with partition, record and group counts. There is no automatic retention policy.

| Event | Behavior |
|---|---|
| Process killed after success | Restart with the same intact directory to recover the acknowledged record. |
| Process dies before the reply | A complete valid record can be recovered. Retrying may duplicate it. |
| Partial header with a matching magic prefix or partial body after a valid header | Only the newest file may be truncated to its last complete record. The repaired file is synced. |
| Bad magic, invalid length, checksum mismatch, inconsistent topic history, segment gap or incomplete older segment | Startup fails. Investigate the files before restarting. |
| Storage I/O fails during append | The broker rolls back the pending index entry and blocks further writes until restart. Recovery resolves any uncertain bytes. |

The verified crash model is termination of the broker process on a functioning local filesystem. Power-loss behavior depends on the filesystem and device. A valid prefix can also result from external deletion of whole trailing records or segments, which these checks cannot detect. A single local copy cannot reconstruct lost bytes.

## Concurrent access

One mutex per Broker protects the topic map and all its logs. Each create, append or read takes the mutex for its access to the stored state. An append chooses an offset and inserts the corresponding payload under the same lock. A read copies its result before releasing the lock. Threads can use that owned copy independently. The mutex also makes the broker noncopyable. The server shares one instance by reference.

Each operation takes effect as a single step relative to other broker operations. Two successful appends to the same partition get distinct offsets in insertion order. Concurrent requests can acquire the lock in either order, regardless of arrival time. A reader at the old end may see either a caught-up reply or the new record. Replies on different connections can arrive in a different order from the inserts. Separate API calls acquire the lock independently.

The coarse lock serializes access even across different partitions. This keeps map growth, vector reallocation, offset assignment and writes to the shared log straightforward. Workers perform network I/O and frame decoding outside the broker lock. Workers report errors through `src/net/log.hpp`, which holds its own mutex for one line of output.

## A request across processes

The server creates one Broker before entering its accept loop. Each CLI invocation connects to that process over IPv4 loopback. A client that closes its connection leaves the broker and its records available to the next client.

```text
Client process                       Server process
encode_request
    |
send_frame  -------- TCP -------->   receive_frame
                                         |
                                     handle_request calls the Broker
                                         |
receive_frame <----- TCP ---------   send_frame
    |
decode_response
```

`src/net/tcp.cpp` uses blocking POSIX sockets. A single acceptor moves each connected socket into a FIFO queue. Moving a Socket transfers ownership of its descriptor and sets the source to -1. The worker that takes the socket owns it for the entire session. The destructor closes it when the session ends.

Four reusable C++20 worker threads process independent connections. Each processes one frame and its reply at a time, preserving request order on that connection. A 10-second timeout applies to each blocking send or receive call. A peer that keeps making progress can hold its worker longer. Four such peers can keep later clients waiting.

### Backpressure

The queue has a separate mutex. Idle workers wait on a condition variable until an accepted socket is available or the worker receives a stop request. After the eighth queued socket, the sole acceptor waits for a free slot before returning to `accept()`. Waiting releases the queue mutex so another thread can make progress. Both sides recheck the condition under the lock after waking. A worker releases the queue lock before handling its client.

The application holds at most four worker-owned client sockets and eight waiting sockets. The operating system also has a finite listen backlog. A successful TCP connect can precede acceptance by the application. Under sustained overload a client can time out, and a queued request may still execute later. The queue bounds accepted connections only. It provides no limit on retained records.

The worker array is destroyed before the queue and broker during stack unwinding. Each `std::jthread` requests stop and joins. A stop request wakes an idle queue wait or calls `shutdown` on the active socket to interrupt blocking I/O. Ctrl+C and SIGTERM end the process immediately. This is safe because every acknowledged write is already synced.

TCP preserves byte order and can split or combine writes. The receiver loops until it has four bytes of length, checks that length and then collects exactly that many body bytes. A partial frame at disconnect is discarded. A zero length or a length above the receiving socket's limit closes that session before allocating the body. A malformed body inside a complete frame gets an error reply. Since the next frame boundary is known, that connection can continue.

## Binary protocol

All multi-byte integers are unsigned, most significant byte first. Both directions use a four-byte body length followed by the body. The length excludes its own four bytes. Body sizes range from 1 through 1,048,576 bytes. Poll responses allow 16 additional bytes for an offset and receipt. Replicated servers allow 20 additional request bytes for a copy's term and position and reject other oversized operations. `src/net/protocol.cpp` handles dispatch.

Requests begin with a one-byte operation, a two-byte topic length and that many topic bytes (1 to 65,535). For operations 1 through 6, setting bit `0x40` adds a two-byte field immediately after the topic. It carries the partition count on create and a partition ID on the others. The defaults are count 1 and ID 0. The extra bytes count toward the 1 MiB limit. Operations 7 through 13 forbid the field. The table lists the base codes and the data following this prefix. Every response starts with a one-byte status.

| Operation | Code | Remaining request bytes | Bytes after success status 0 |
|---|---|---|---|
| Create | 1 | None | None |
| Append | 2 | All payload bytes, possibly empty | Eight-byte assigned offset |
| Read | 3 | Eight-byte requested offset | All record bytes, possibly empty |
| Poll | 4 | Two-byte group length and group bytes | Eight-byte offset, eight-byte receipt and payload |
| Commit | 5 | Two-byte group length, group bytes, eight-byte processed offset and eight-byte receipt | Eight-byte next offset |
| Position | 6 | Two-byte group length and group bytes | Eight-byte next offset |
| Partitions | 7 | None | Two-byte partition count |
| Sync on leader | 8 | Name of the last group copied, empty to start | Eight-byte follower next offset, eight-byte leader next offset and the last group copied, empty when finished |
| Probe on follower | 9 | Eight-byte term, then the leader's eight-byte next offset and four-byte history CRC | Eight-byte next offset and four-byte history CRC |
| Copy on follower | 10 | Eight-byte term, eight-byte expected offset, four-byte preceding history CRC and payload | Eight-byte next offset and four-byte updated history CRC |
| Promote | 11 | Two-byte follower port | Eight-byte new term |
| Role | 12 | None | One-byte role (0 behind, 1 ready, 2 leader), eight-byte term, eight-byte next offset and two-byte follower port, zero on a follower |
| Copy group on follower | 13 | Eight-byte term, eight-byte group next offset, four-byte history CRC up to it, eight-byte receipt and group name | Eight-byte next offset and four-byte history CRC |

Replication status codes are 11 for the wrong server role, 12 for an unavailable or unsuccessful peer exchange, 13 for incompatible histories, 14 for a locally stored append with uncertain follower confirmation, 15 for an append or promotion rejected because the follower is missing earlier records and 16 for a request from an outdated leader. In a peer reply, status 16 is followed by the receiver's eight-byte term. If a producer receives 16, the new leader does not hold that record, although the old leader's own log may. Statuses 12, 13 and 15 on a producer append occur before its local write. On `sync`, status 12 can also mean that catch-up stopped partway. Phase 7.2 returned only one offset from `sync`, and Phase 7.4 added the term to peer requests, so use the same FluxMQ version for the CLI and both brokers. A directory from Phase 7.2 or 7.3 joins term 1 the first time it starts. Run `sync` once to make its follower ready.

Other replies consist of just a status byte. Status 1 means topic already exists with the requested count, 2 means caught up, 3 means unknown topic, 4 means offset beyond the partition end, 5 means malformed request or invalid count, 6 means storage error, 7 means group busy, 8 means invalid or stale commit, 9 means invalid partition and 10 means an existing topic has a different count. A successful read of an empty record carries status 0. The protocol accepts embedded zero bytes, while command-line arguments are restricted by the operating system's argument format.

For example, appending `placed` to `orders` uses 19 bytes. The body has 1 operation byte, 2 topic-length bytes, 6 topic bytes and 6 payload bytes. Its decimal length of 15 is hexadecimal `0f`.

```text
00 00 00 0f | 02 | 00 06 | 6f 72 64 65 72 73 | 70 6c 61 63 65 64
body length   op   length  orders               placed
```

For the same append to partition 1 of a topic with at least two partitions, the operation becomes `0x42` and the body grows to 17 bytes. The two bytes after the topic specify partition 1. The parser in `src/topic_prefix.hpp` checks the flag before consuming those bytes so a payload beginning with `00 01` in an older frame remains intact.

```text
00 00 00 11 | 42 | 00 06 | 6f 72 64 65 72 73 | 00 01 | 70 6c 61 63 65 64
body length   op   length  orders               ID      placed
```

The first append to an empty partition returns a nine-byte body with success and offset zero. The caller already knows which partition it selected.

```text
00 00 00 09 | 00 | 00 00 00 00 00 00 00 00
body length   ok   offset
```

The server's storage mode determines acknowledgement semantics. The network request format is identical in both modes.

## Why these boundaries

The log length supplies the next offset. A separate counter could drift from the stored records on a failed append. Vectors provide indexed reads and amortized constant-time insertion at the end, plus the cost of owning payload bytes. Copying on read gives callers independent lifetimes across subsequent writes and broker destruction. The map and vectors remain private so layout changes can preserve the public operations.

Keeping socket I/O outside the core lets tests exercise the same broker through direct C++ calls and real TCP connections. Direct offset-to-index mapping depends on retaining every offset starting at zero in each partition.
