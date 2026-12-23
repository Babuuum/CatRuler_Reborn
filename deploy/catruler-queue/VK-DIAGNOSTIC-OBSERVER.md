# VK diagnostic observer

The run-once supervisor can forward one bounded observation after the stock
child status has been decoded, the child reaped, and the stock fence cleared
where applicable. It uses a fresh invocation UUID and a private unnamed Unix
datagram pair per child. A full or absent socket drops the observation. The
child and supervisor have no spool access on this path and receive no collector
acknowledgment. Before opening the pair, the supervisor checks its soft
`RLIMIT_NOFILE` and counts `/proc/self/fd` entries. It skips the pair when
the budget is unknown or fewer than 24 slots would remain for the stock launch.
A failed setup closes both optional descriptors before launch.

## Offline provisioning is on hold

The collector is a separate process with entry point
`python -m tools.catruler_vk_observer`. Before any production provisioning, review
the host's unified cgroup and the supervisor's actual argv against the
checked-in `catruler-queue.service`. The collector requires UID and GID 0, the
exact `/system.slice/catruler-queue.service` cgroup, and the unit's exact supervisor
argv, checked using the credential PID. Host or namespace layouts that cannot
supply this evidence remain on hold.

The fixed paths are `/run/catruler-vk-observer/observer.sock` and
`/var/lib/catruler-vk-observer/observations.sqlite3`. Offline provisioning must
supply root-owned private directories with protected, root-owned ancestors and
a single-link root-owned private SQLite file, initially empty. The observer
binds only a vacant socket path. Restart after a stale socket requires an
operator to verify the previous collector has stopped and clear its socket
before launching a new collector. This repository change installs no unit or
grants. There is no worker spool access or PostgreSQL integration.

## Persistence and evidence

The observer revalidates the bounded wire packet and commits first arrival per
invocation to local SQLite with FULL synchronous rollback journaling, up to
4096 rows and 4096 4 KiB database pages. A duplicate invocation preserves the
original row and arrival time. Busy or full storage drops the current packet.
There is no retention deletion or replay. Storage durability depends on the
local filesystem and its sync guarantees.

The packet carries normalized operation records with opaque run/slot/attempt/
owner UUIDs, due and lease epoch, operation and sequence, bounded timing and
HTTP status, marks and failure enums. Version 3 adds closed guard and VK error
categories. The existing grant success marks describe poster acceptance.
The grant-armed mark describes the bound transport installing a one-use upload
capability. Version 3 records `INNER` immediately before invoking the leaf
handler after the final gate and transport factory succeed. A recorded HTTP
status comes from that handler returning an HTTP response. Entering the leaf
alone establishes only handler invocation. Typed DNS and TLS causes can refine
a broad connect error through at most three explicit cause links. Connect,
read, write and pool timeouts have distinct codes.

`CLOSE_OK` or `CLOSE_FAILED` describes the actual response stream close,
including when HTTPX closes the stream at EOF. An already-closed response
provides no new close result. A read failure is recorded separately from a
close failure or a body-size refusal.

Raw target labels, captions, tokens, URLs and error text stay outside the wire.
Decoded packets retain their wire version. Versions 1 and 2 use the earlier
chronology semantics. Version 1 lacks the known-post correlation for independent
verification.

An authorized reader supplies the earliest canonical occurrence and due, plus
the exact stock intent attempt, owner, epoch, stage, ordinal and sequence. A
temp intent covers grant and upload at that sequence. Verification also needs
the exact positive post agreed by the appointment and successful wall receipt.
The verification record carries the attempt UUID, owner UUID, lease epoch
and positive VK post ID as separate fields. A raw asyncpg owner is encoded
from its 16 UUID bytes. An accepted post can carry comparison marks without
a confirmation mark. Confirmation is marked after the stock queue call returns.
The pure correlation helper returns only matching records or
`ABSENT_NOT_OBSERVED`. Evidence is advisory. Missing or unmatched evidence
cannot establish network absence, publication acceptance, or authorization. The
observer cannot recover old root causes or historical packets.
