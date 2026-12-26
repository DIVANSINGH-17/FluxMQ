# Operations

FluxMQ listens on loopback only and has no authentication. Anyone who can run programs on the machine can use it. Do not forward its port to a network.

## Start and stop

Give each server its own local data directory. See the [README](../README.md#replicate-one-partition-in-three-terminals) for the commands. Stop with Ctrl+C or SIGTERM. Every acknowledged write is already on disk, so stopping needs no preparation. Startup reads the whole log, so it takes longer as the log grows.

## Check health

```sh
./build/fluxmq role 9100 orders
./build/fluxmq role 9101 orders
```

A healthy pair shows one leader and one follower with the same term and next offset, and the follower is `ready to promote`. The offsets can differ for a moment while an order is being copied.

| What you see | Meaning | Action |
|---|---|---|
| Follower `not ready to promote` | It may lack records | Run `sync` on the leader |
| Two leaders | One has not yet heard about a promotion | Run `sync` on the one with the higher term |
| Two leaders with the same term | Both were promoted | Decide which history to keep and promote that broker again |
| Two followers | The leader was restarted with `--follower` | Promote a ready one |

Error messages go to standard error. `Group position not copied` means a commit reached only the leader. It is repaired by the group's next commit or by `sync`.

## Planned maintenance

1. Confirm that the follower is `ready to promote`.
2. Run `promote FOLLOWER_PORT TOPIC LEADER_PORT`, then `sync FOLLOWER_PORT TOPIC`. The old leader becomes a follower.
3. Send producers and consumers to the new leader.
4. Stop the old leader, do the work and restart it with `--follower`. Writes are refused while it is down.
5. Run `sync` on the leader.

## The leader is lost

1. Run `role` on the follower. Continue only if it is `ready to promote` and is the leader's current follower.
2. Run `promote`. Give it the port where its next follower will run.
3. Start that follower, either from the old leader's directory with `--follower` or with a new empty directory.
4. Run `sync` on the new leader. It accepts orders once this finishes.
5. If `sync` reports `replica histories disagree`, move the old leader's directory aside and repeat steps 3 and 4 with an empty one. The old log can hold one order that was never confirmed.

If the follower is not ready, recover the old leader's disk instead. There is no forced promotion.

## Storage

- **Space.** Records are never deleted. Watch the free space and plan for growth. A full disk makes writes fail with `storage error`, and the server refuses further writes until it restarts. Free some space first. An incomplete last record is removed at startup.
- **Backup.** Stop the server, copy the whole directory including `replica.state`, then restart. Do not edit or remove individual files. Restore a replicated broker only as a follower or after setting its old peer aside, because a backup lacks everything confirmed since.
- **Damage.** A checksum error stops startup and leaves the files unchanged. In a pair, move the damaged directory aside and rebuild it from the other broker with `sync`.

## Upgrade

Upgrade both brokers and the CLI together, since the messages between them can change. Stop both servers, back up both directories, install the new version, start both with their current roles and run `sync`. An older version may be unable to open a log written by a newer one.

## Containers

These commands have been run on ARM64 Docker Desktop. See the [roadmap](ROADMAP.md#phase-9) for what is still open.

```sh
docker build --target test .
docker compose up --build -d
docker compose exec leader fluxmq append 9100 orders Pizza
docker compose exec leader fluxmq read 9101 orders 0
docker compose down
```

The first command runs the tests on Linux. The containers share one private network because FluxMQ listens on loopback only, so clients run inside it with `exec`. Data stays in two named volumes. After a promotion, swap the two roles in `compose.yaml`, since the saved state refuses an outdated `--leader`.
