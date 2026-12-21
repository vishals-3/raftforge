# Architecture

## Shape

```
client ──propose──▶ Leader Node ──AppendEntries──▶ Followers
                       │  ▲                            │
                       │  └──── AppendEntriesReply ────┘
                       ▼
                 commit index ──▶ apply ──▶ KV state machine
```

`Node` is a pure state machine over ticks and RPCs: `tick(now)` and
`handle(rpc)` both return `[(destination, rpc)]`. It owns no threads,
sockets, or wall clock. `Cluster` (sim.py) is one transport: a seeded
priority queue of in-flight messages with configurable delay, drop
rate, partitions, and crash/restart. Determinism is the point — a
failing chaos run replays exactly from its seed.

## Why the tricky rules matter

**Election restriction.** Without comparing last-log term/index in
RequestVote, a node that missed committed entries could win an
election and overwrite them. The vote rule plus majority intersection
is what makes "committed ⇒ present in every future leader" hold.

**Figure-8 commit rule.** Counting replicas to commit an entry from a
*previous* term is unsafe: that entry can still be overwritten by a
leader from a later term that doesn't have it, even if a majority
stored it. So `_advance_commit` only counts current-term entries;
the election no-op gives every leader a current-term entry to commit
behind, which also unblocks ReadIndex.

**Fast backtracking.** Naive nextIndex decrement is O(log length)
round trips for a follower that diverged during a long partition.
Conflict hints (`XTerm` = term at the conflicting index, `XIndex` =
first index of that term, `XLen` = follower log length) let the
leader jump straight to the divergence point.

**ReadIndex, not leader leases.** Leases depend on clock bounds.
ReadIndex needs no clock assumption: quorum heartbeat ack proves the
leader still leads at read time, and waiting for `lastApplied ≥
commitIndex-at-read-start` proves the read sees every write that
completed before it. Cost is one heartbeat round trip (p50 3 ticks
in the sim, same as a write's commit path).

**Snapshots.** When `lastApplied - snapshotIndex ≥ threshold`, the
log prefix is replaced by a dummy entry at the snapshot boundary, so
all indices stay absolute and `_term_at` works uniformly across the
boundary. A follower whose `nextIndex` falls at or below the
leader's snapshot point gets `InstallSnapshot`; it retains its log
suffix only if the boundary entry's term agrees.

**Persistence.** Term/vote/log/snapshot are the hard state: losing a
recorded vote can elect two leaders in one term. Writes go to a temp
file, fsync, then atomic rename, so a crash mid-write leaves either
the old or the new state, never a torn one. Commit index is
persisted as an optimization; safety doesn't depend on it (it is
relearned from the leader), but it lets a restarted node re-apply
immediately.

## Invariants checked by the simulator

1. **Election safety** — at most one leader observed per term, across
   the whole run.
2. **Log matching** — same (index, term) ⇒ same command on every node.
3. **State machine safety** — same index applied ⇒ same command on
   every node.

These are asserted after partition/chaos scenarios, not just in the
happy path.

## Deliberate omissions

Membership changes (joint consensus), chunked snapshots, client
session dedup, and a real network transport. Each is a contained
addition behind the existing seams; none changes the safety core.
