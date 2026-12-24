# VK peer lifetime B prototype

This scratch prototype targets base `67f5cc59cc98c152e50cacbd8026111fa831a426`
and tree `f6cbd4e89d0b75ff8d6d50de2bf091e0a24a8ac3`. It is pending parent
review and production qualification.

## Scope and operation

The supervisor defaults to the existing observer path. The source-only
`--vk-peer-b` flag allows one enrollment for a validated single-occurrence
admin plan. Preflight and ordinary plans retain the existing paths, including
the legacy observer; no B control socket is opened for either. An invalid
admin envelope or unavailable B capability in an explicitly opted-in admin
run leaves B absent without falling back to legacy. The supervisor remains
idle with no attempt while the bounded deadline is more than 20 minutes
away. On separate existing scheduler ticks inside that window and before
preparation, it makes at most one nonblocking request and samples at most
one grant. A cold start at or after preparation, a missing broker or a late,
malformed or unavailable grant leaves B observation absent. Optional ordinary
exceptions seal only the diagnostic path; the stock launch, authority and
result continue unchanged.

The candidate broker has distinct root-protected control and SQLite paths.
Both sides check live control credentials and pin the expected command line,
executable and cgroup using the Linux x86_64 peer-pidfd ABI. The broker grants
one end of a new unnamed Unix sequenced-packet pair, closes its own copy of
that end, and makes at most one grant attempt per process lifetime. The grant
binds the admin generation, occurrence, due time, one-use challenge, and
invocation. The supervisor checks descriptor headroom before stock spawns
and keeps the broker descriptor out of worker pass lists.

The existing child datagram carries the stock capsule. After the publication
child has been reaped and the fence cleared, the supervisor makes one
nonblocking DATA send. DATA expires at the supervisor's bounded monotonic
deadline. The broker can drain the pre-deadline packet for three further
minutes, including after sender reap. The broker validates one frame and
appends the canonical capsule using the existing spool bounds and invocation
deduplication. The challenge is ephemeral. Receipts are advisory and have
no effect on stock publication or status.

## Verification and release gates

Run the following offline from the checkout with the cached dependencies on
`PYTHONPATH`:

```sh
python3.13 -m pytest -q -rs f6_tests/test_vk_diagnostic_peer.py \
  f6_tests/test_vk_diagnostics.py f6_tests/test_vk_diagnostic_observer.py \
  f6_tests/test_queue_supervisor.py
```

The reciprocal live fixture requires Unix pathname bind, socket peer
credentials and peer pidfds, and the stock IPC cases require
`SO_PASSCRED`. The current managed sandbox denies those operations. The
unnamed socket-pair custody fixture can still transfer rights to a real
subprocess and drain and reopen the SQLite spool after reap. It exercises
transport and durability independently of live control authentication.

Prior Ubuntu 6.8 nonroot evidence covers 24 of 24 synthetic post-reap cases.
K2 remains mandatory on the exact Ubuntu kernel with an isolated root system
manager. It must qualify the candidate unit, executable and path pins,
healthy cold timing, and pressure, malformed-frame and cleanup cases. The
source changes have no installation or deployment instructions. The
separately scoped composed PostgreSQL and scripted VK validation, and parent
review before any immutable freeze, remain pending.
