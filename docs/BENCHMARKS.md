# Benchmarks

Measured on 2026-12-26 on an Apple M2 with 8 GB of memory, macOS 27.2 and Apple Clang 21 with `-O3`. Each figure is the median of three rounds of 0.5 seconds. Client and servers shared the machine over loopback, and other programs were running. Use these numbers to compare versions of FluxMQ, not to predict production performance.

| Storage | Operation | Clients | Bytes | Connection | Before, ops/s | After, ops/s | Change | After p50 µs | After p99 µs |
|---|---|---|---|---|---|---|---|---|---|
| memory | append | 1 | 100 | keep | 29,429 | 58,928 | 2.0× | 16 | 33 |
| memory | append | 4 | 100 | keep | 71,869 | 150,418 | 2.1× | 23 | 63 |
| memory | append | 1 | 100 | reconnect | 16,001 | 17,919 | 1.1× | 56 | 85 |
| disk | append | 1 | 100 | keep | 14,126 | 16,137 | 1.1× | 58 | 153 |
| disk | append | 4 | 100 | keep | 20,071 | 20,536 | 1.0× | 186 | 330 |
| disk | append | 1 | 65536 | keep | 1,327 | 3,496 | 2.6× | 140 | 2,693 |
| disk | read | 1 | 100 | keep | 17,873 | 51,012 | 2.9× | 20 | 39 |
| disk | read | 4 | 100 | keep | 39,535 | 128,572 | 3.3× | 26 | 84 |
| disk | read | 1 | 65536 | keep | 1,612 | 12,383 | 7.7× | 75 | 134 |
| replicated | append | 1 | 100 | keep | 4,318 | 7,013 | 1.6× | 139 | 198 |
| replicated | append | 4 | 100 | keep | failed or not reached | 7,217 | — | 539 | 761 |
| replicated | append | 1 | 65536 | keep | failed or not reached | 2,458 | — | 364 | 1,520 |

Before is the code at the end of Phase 7.5. The replicated workload with four clients failed there, which ended that run before the last workload.

`fsync` on macOS returns before the drive empties its own cache, so disk appends are faster here than on a system that waits for the drive. They also do not show power-loss safety.

## What the measurements led to

| Finding | Change |
|---|---|
| Replicated appends failed after several thousand records. Two new peer connections per append used up the 16,384 local ports. | The leader reuses one connection to its follower. |
| Reading a 64 KB record took about 0.6 ms, mostly in a CRC that handled one bit at a time. | The CRC uses lookup tables and handles eight bytes at a time. The values are unchanged. |
| Each frame needed two `send` calls. | Header and body go out together. |
| Every disk read opened and closed its segment file. | The most recently read segment stays open. |
| A CLI-style client that reconnects for each request is several times slower than one that keeps its connection. | None in the server. Long-running clients should reuse a connection. |

Disk appends with 100-byte records barely changed. Their cost is one disk sync per record under a single lock, so four clients gain little over one. Syncing several waiting records together is the next candidate. Writes deliberately reopen their segment each time to notice a moved or replaced file.

## Run it

```sh
cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release -DFLUXMQ_BENCHMARKS=ON
cmake --build build/release
python3 bench/run.py build/release/fluxmq build/release/fluxmq_load
```

This takes about half a minute. It starts its own servers with temporary directories. Optional arguments set the rounds and the seconds per round. Reconnecting clients stop after 1,000 connections to protect the machine's ports, so wait half a minute between runs.
