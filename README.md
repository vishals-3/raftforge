# raftforge

[![CI](https://github.com/vishals-3/raftforge/actions/workflows/ci.yml/badge.svg)](https://github.com/vishals-3/raftforge/actions/workflows/ci.yml)

A Raft consensus implementation with a linearizable key-value store
(`put` / `get` / `delete` / `cas`), in dependency-free Python 3.11+.
The core is tick-driven and transport-agnostic; a deterministic
simulator provides delay, message drops, partitions, and
crash/restart so safety properties are testable exactly, seed by seed.

## What's implemented

- **Leader election** with randomized timeouts and the election
  restriction (a vote only goes to a candidate whose log is at least
  as up-to-date), so a stale node can never become leader and lose
  committed data.
- **Log replication** with the Figure-8 rule: a leader advances the
  commit index by counting replicas only for entries from its own
  term; older entries commit indirectly behind a current-term entry
  (the leader appends a no-op on election for exactly this).
- **Fast log backtracking** via `XTerm`/`XIndex`/`XLen` conflict
  hints: a divergent follower converges in O(terms) round trips
  instead of one entry at a time.
- **Snapshots + log compaction**, with `InstallSnapshot` catch-up for
  followers that fall behind the compaction point.
- **Linearizable reads via ReadIndex**: the leader records its commit
  index, confirms leadership with a heartbeat quorum, and serves the
  read only after applying up to that index. A partitioned ex-leader
  cannot serve stale reads.
- **Persistence**: hard state (term, vote, log, snapshot) written with
  fsync + atomic rename, recovered on restart.
- **Invariant checker** in the simulator: election safety (≤1 leader
  per term), log matching, and state-machine safety, asserted after
  chaos runs with drops and partitions.

## Quickstart

```python
import sys; sys.path.insert(0, "src")
from raftforge import Cluster

c = Cluster(5, seed=7)
c.wait_leader()
c.put("acct", 100)
c.cas("acct", expect=100, value=80)     # True; stale expect -> False
c.linearizable_get("acct")              # 80, via ReadIndex
c.partition([{0, 1}, {2, 3, 4}])        # minority side cannot commit
c.heal()
c.check_invariants()
```

## Tests and benchmarks

```bash
python3 -m unittest discover -s tests -v   # 8 tests
python3 bench/bench.py
```

Measured (deterministic simulator; 1 tick ≈ 1 network hop):

| Scenario | Result |
|---|---|
| Election + no-op commit, n=3 / n=5 | 14 / 16 ticks |
| 2,000 pipelined puts to commit, n=3 / n=5 | 3 ticks |
| Sequential put latency, n=5 | p50 3, p95 3 ticks |
| ReadIndex get latency, n=5 | p50 3, p95 3 ticks |
| Snapshot catch-up after 500 missed writes | 4 ticks |

Tests cover: election + replication to all nodes, CAS contention,
minority partition cannot commit (and majority keeps serving),
leader crash preserving committed writes, snapshot catch-up of a
lagging follower, persistence across restart, a chaos run (10% drops,
partition + heal) where every acknowledged write stays readable, and
the single-node degenerate case.

## Honest limits

- The simulator is the transport: there is no socket/gRPC server yet.
  The `Node` API (`tick`, `handle(rpc) -> [(dst, rpc)]`) is the seam
  where a real transport plugs in.
- No joint-consensus membership changes; cluster size is fixed.
- Snapshots are whole-state JSON, fine for a KV store of this size,
  not chunked/streamed like production Raft libraries.
- Clients talk to the leader directly; no client-session dedup table
  for exactly-once retries across leader changes.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the design and the safety
argument. MIT licensed.
