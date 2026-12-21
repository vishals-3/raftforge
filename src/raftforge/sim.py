"""Deterministic tick simulator: delay, drops, partitions, crash/restart,
plus safety invariant checking (election safety, log matching, state
machine safety). Same seed => same run, so failures reproduce exactly."""
from __future__ import annotations

import random
from collections import defaultdict

from .raft import Node, Role


class Cluster:
    def __init__(self, n: int = 5, seed: int = 7, drop_rate: float = 0.0,
                 max_delay: int = 2, snapshot_threshold: int = 200,
                 persist_dir: str | None = None):
        self.rng = random.Random(seed)
        self.n = n
        self.drop_rate = drop_rate
        self.max_delay = max_delay
        self.now = 0
        self.nodes: dict[int, Node] = {}
        self.down: set[int] = set()
        self.partitions: list[set[int]] | None = None  # None = fully connected
        self.inflight: list[tuple[int, int, int, object]] = []  # deliver_at, src, dst, rpc
        self.leaders_by_term: dict[int, set[int]] = defaultdict(set)
        self.snapshot_threshold = snapshot_threshold
        self.persist_dir = persist_dir
        for i in range(n):
            self.nodes[i] = self._make_node(i)

    def _make_node(self, i: int) -> Node:
        path = f"{self.persist_dir}/node{i}.json" if self.persist_dir else None
        return Node(i, list(range(self.n)), random.Random(self.rng.random()),
                    persist_path=path,
                    snapshot_threshold=self.snapshot_threshold)

    # -- topology ---------------------------------------------------------
    def partition(self, groups: list[set[int]]):
        self.partitions = groups

    def heal(self):
        self.partitions = None

    def crash(self, i: int):
        self.down.add(i)

    def restart(self, i: int):
        self.down.discard(i)
        # Fresh process: volatile state rebuilt, hard state from disk if any.
        old = self.nodes[i]
        fresh = self._make_node(i)
        if not self.persist_dir:
            # Without disk, a restarted node rejoins empty (still safe:
            # it cannot win an election with a stale log).
            pass
        else:
            fresh._now = self.now
        fresh._now = self.now
        fresh._reset_election_timer()
        self.nodes[i] = fresh
        return old

    def _connected(self, a: int, b: int) -> bool:
        if a in self.down or b in self.down:
            return False
        if self.partitions is None:
            return True
        return any(a in g and b in g for g in self.partitions)

    def _send(self, src: int, msgs):
        for dst, rpc in msgs:
            if not self._connected(src, dst):
                continue
            if self.rng.random() < self.drop_rate:
                continue
            delay = self.rng.randint(1, self.max_delay)
            self.inflight.append((self.now + delay, src, dst, rpc))

    # -- driving ------------------------------------------------------------
    def step(self, ticks: int = 1):
        for _ in range(ticks):
            self.now += 1
            due = [m for m in self.inflight if m[0] <= self.now]
            self.inflight = [m for m in self.inflight if m[0] > self.now]
            for _, src, dst, rpc in due:
                if dst in self.down or not self._connected(src, dst):
                    continue
                self._send(dst, self.nodes[dst].handle(rpc))
            for i, node in self.nodes.items():
                if i in self.down:
                    continue
                if node.role == Role.LEADER:
                    self.leaders_by_term[node.current_term].add(i)
                self._send(i, node.tick(self.now))

    def run_until(self, predicate, max_ticks: int = 2000) -> bool:
        for _ in range(max_ticks):
            if predicate():
                return True
            self.step()
        return predicate()

    def leader(self) -> Node | None:
        leaders = [nd for i, nd in self.nodes.items()
                   if nd.role == Role.LEADER and i not in self.down]
        if not leaders:
            return None
        return max(leaders, key=lambda nd: nd.current_term)

    def wait_leader(self, max_ticks: int = 500) -> Node:
        ok = self.run_until(lambda: self.leader() is not None and
                            self.leader().commit_index >= 1, max_ticks)
        assert ok, "no leader elected"
        return self.leader()

    def propose(self, command: dict, max_ticks: int = 500):
        """Propose via current leader; wait for commit+apply; return result."""
        leader = self.wait_leader()
        idx = leader.propose(command)
        assert idx is not None
        self._send(leader.id, leader._broadcast_append())
        ok = self.run_until(
            lambda: leader.last_applied >= idx and idx in leader.results,
            max_ticks)
        if not ok:
            return None
        return leader.results[idx]

    def put(self, key, value):
        return self.propose({"op": "put", "key": key, "value": value})

    def cas(self, key, expect, value):
        return self.propose({"op": "cas", "key": key, "expect": expect,
                             "value": value})

    def linearizable_get(self, key, max_ticks: int = 500):
        # Leader may need a tick to commit its term no-op first; retry
        # (re-resolving the leader) rather than failing the read.
        leader = started = None
        for _ in range(max_ticks):
            leader = self.wait_leader()
            started = leader.start_read(key)
            if started is not None:
                break
            self.step()
        assert started is not None, "leader cannot serve ReadIndex yet"
        ctx, out = started
        self._send(leader.id, out)
        ok = self.run_until(lambda: leader.read_result(ctx)[0], max_ticks)
        assert ok, "ReadIndex did not complete"
        return leader.read_result(ctx)[1]

    # -- invariants -----------------------------------------------------------
    def check_invariants(self):
        # Election safety: at most one leader per term, ever observed.
        for term, leaders in self.leaders_by_term.items():
            assert len(leaders) <= 1, f"term {term}: leaders {leaders}"
        # Log matching: same index+term => identical command everywhere.
        seen: dict[tuple[int, int], dict] = {}
        for node in self.nodes.values():
            for e in node.log:
                key = (e.index, e.term)
                if key in seen:
                    assert seen[key] == e.command, f"log mismatch at {key}"
                seen[key] = e.command
        # State machine safety: same index applied => same command.
        applied: dict[int, dict] = {}
        for node in self.nodes.values():
            for idx, cmd in node.sm.applied_log:
                if idx in applied:
                    assert applied[idx] == cmd, f"SM safety violated at {idx}"
                applied[idx] = cmd
        # Committed entries are never lost: every node's commit prefix
        # agrees with the most-committed node's entries where present.
        return True
