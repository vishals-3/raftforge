"""Raft consensus core: election, log replication, snapshots, ReadIndex.

Tick-driven and transport-agnostic: a Node consumes RPCs and emits
(destination, rpc) pairs. The simulator (sim.py) provides the network;
a real deployment would plug in sockets/gRPC behind the same interface.

Safety rules implemented, following Ongaro & Ousterhout (2014) and the
MIT 6.824 lab refinements:
  * Election restriction: a candidate only gets a vote if its log is at
    least as up-to-date (last term, then last index).
  * Leader completeness / Figure-8 rule: a leader only advances commit
    by counting replicas for entries from its *current* term; older
    entries commit indirectly behind one of those.
  * Fast log backtracking: AppendEntries rejections carry XTerm/XIndex/
    XLen conflict hints so a divergent follower converges in O(terms),
    not O(entries), round trips.
  * Snapshots: log compaction up to lastApplied plus InstallSnapshot
    for followers that fall behind the compaction point.
  * Linearizable reads via ReadIndex: the leader records its commit
    index, confirms leadership with a heartbeat quorum, then serves the
    read once its state machine has applied up to that index. A deposed
    leader that cannot reach a quorum cannot serve the read.
"""
from __future__ import annotations

import json
import os
import random
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional


class Role(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class Entry:
    term: int
    index: int
    command: dict  # {"op": "put"|"del"|"cas"|"noop", "key":..., "value":..., "expect":...}

    def to_json(self):
        return {"term": self.term, "index": self.index, "command": self.command}

    @staticmethod
    def from_json(d):
        return Entry(d["term"], d["index"], d["command"])


# --- RPCs -----------------------------------------------------------------
@dataclass
class RequestVote:
    term: int
    candidate_id: int
    last_log_index: int
    last_log_term: int


@dataclass
class RequestVoteReply:
    term: int
    vote_granted: bool
    voter_id: int


@dataclass
class AppendEntries:
    term: int
    leader_id: int
    prev_log_index: int
    prev_log_term: int
    entries: list  # list[Entry]
    leader_commit: int
    read_ctx: Optional[int] = None  # ReadIndex heartbeat piggyback


@dataclass
class AppendEntriesReply:
    term: int
    success: bool
    follower_id: int
    match_index: int = 0
    # conflict hints (fast backtracking)
    x_term: int = -1
    x_index: int = -1
    x_len: int = -1
    read_ctx: Optional[int] = None


@dataclass
class InstallSnapshot:
    term: int
    leader_id: int
    last_included_index: int
    last_included_term: int
    state: dict  # KV snapshot


@dataclass
class InstallSnapshotReply:
    term: int
    follower_id: int


class KVStateMachine:
    """Applied-command store. CAS makes read-modify-write linearizable."""

    def __init__(self):
        self.data: dict[str, Any] = {}
        self.applied_log: list[tuple[int, dict]] = []  # (index, command) for safety checks

    def apply(self, entry: Entry):
        cmd = entry.command
        op = cmd.get("op")
        result = None
        if op == "put":
            self.data[cmd["key"]] = cmd["value"]
            result = cmd["value"]
        elif op == "del":
            result = self.data.pop(cmd["key"], None)
        elif op == "cas":
            cur = self.data.get(cmd["key"])
            if cur == cmd.get("expect"):
                self.data[cmd["key"]] = cmd["value"]
                result = True
            else:
                result = False
        elif op == "noop":
            result = None
        else:
            raise ValueError(f"unknown op {op!r}")
        self.applied_log.append((entry.index, cmd))
        return result

    def snapshot(self) -> dict:
        return dict(self.data)

    def restore(self, state: dict):
        self.data = dict(state)


class Node:
    def __init__(self, node_id: int, peers: list[int], rng: random.Random,
                 persist_path: Optional[str] = None,
                 election_timeout=(10, 20), heartbeat_interval: int = 3,
                 snapshot_threshold: int = 200):
        self.id = node_id
        self.peers = [p for p in peers if p != node_id]
        self.rng = rng
        self.persist_path = persist_path
        self.election_timeout = election_timeout
        self.heartbeat_interval = heartbeat_interval
        self.snapshot_threshold = snapshot_threshold

        self.role = Role.FOLLOWER
        self.current_term = 0
        self.voted_for: Optional[int] = None
        # log[0] is a dummy at the snapshot boundary so indices are absolute.
        self.log: list[Entry] = [Entry(0, 0, {"op": "noop"})]
        self.snapshot_index = 0
        self.snapshot_term = 0
        self.commit_index = 0
        self.last_applied = 0
        self.sm = KVStateMachine()
        self.results: dict[int, Any] = {}  # index -> apply result (leader client replies)

        self.votes_received: set[int] = set()
        self.next_index: dict[int, int] = {}
        self.match_index: dict[int, int] = {}
        self._election_deadline = 0
        self._heartbeat_deadline = 0
        self._now = 0
        self._reset_election_timer()
        # ReadIndex state
        self._read_seq = 0
        self._pending_reads: dict[int, dict] = {}  # ctx -> {acks:set, read_index, key, done, value}
        self.leader_id: Optional[int] = None
        self._snapshot_state: dict = {}
        if persist_path and os.path.exists(persist_path):
            self._load()

    # -- log helpers --------------------------------------------------------
    @property
    def last_index(self) -> int:
        return self.log[-1].index

    @property
    def last_term(self) -> int:
        return self.log[-1].term

    def _entry_at(self, index: int) -> Optional[Entry]:
        off = index - self.snapshot_index
        if 0 <= off < len(self.log):
            return self.log[off]
        return None

    def _term_at(self, index: int) -> Optional[int]:
        if index == self.snapshot_index:
            return self.snapshot_term
        e = self._entry_at(index)
        return e.term if e else None

    # -- persistence --------------------------------------------------------
    def _persist(self):
        if not self.persist_path:
            return
        state = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "snapshot_state": self._snapshot_state,
            "log": [e.to_json() for e in self.log[1:]],
            "commit_index": self.commit_index,
        }
        tmp = self.persist_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(state, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.persist_path)  # atomic rename: no torn hard state

    def _load(self):
        with open(self.persist_path) as f:
            s = json.load(f)
        self.current_term = s["current_term"]
        self.voted_for = s["voted_for"]
        self.snapshot_index = s["snapshot_index"]
        self.snapshot_term = s["snapshot_term"]
        self._snapshot_state = s.get("snapshot_state", {})
        self.sm.restore(self._snapshot_state)
        self.log = [Entry(self.snapshot_term, self.snapshot_index, {"op": "noop"})]
        self.log += [Entry.from_json(e) for e in s["log"]]
        self.commit_index = s["commit_index"]
        self.last_applied = self.snapshot_index
        self._apply_committed()

    # -- timers ---------------------------------------------------------------
    def _reset_election_timer(self):
        lo, hi = self.election_timeout
        self._election_deadline = self._now + self.rng.randint(lo, hi)

    def tick(self, now: int) -> list[tuple[int, Any]]:
        self._now = now
        out: list[tuple[int, Any]] = []
        if self.role == Role.LEADER:
            if now >= self._heartbeat_deadline:
                self._heartbeat_deadline = now + self.heartbeat_interval
                out += self._broadcast_append()
                for ctx in list(self._pending_reads):
                    if not self._pending_reads[ctx]['done']:
                        out += self._broadcast_append(read_ctx=ctx)
        elif now >= self._election_deadline:
            out += self._start_election()
        return out

    # -- election -------------------------------------------------------------
    def _become_follower(self, term: int):
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = Role.FOLLOWER
        self._pending_reads.clear()
        self._persist()

    def _start_election(self) -> list[tuple[int, Any]]:
        self.role = Role.CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.votes_received = {self.id}
        self.leader_id = None
        self._reset_election_timer()
        self._persist()
        if not self.peers:  # single-node cluster
            return self._become_leader()
        rpc = RequestVote(self.current_term, self.id, self.last_index, self.last_term)
        return [(p, rpc) for p in self.peers]

    def _become_leader(self) -> list[tuple[int, Any]]:
        self.role = Role.LEADER
        self.leader_id = self.id
        self.next_index = {p: self.last_index + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self._heartbeat_deadline = self._now + self.heartbeat_interval
        # No-op entry in the new term: lets prior-term entries commit by
        # counting (Figure-8 rule) and establishes leadership for reads.
        self._append_local({"op": "noop"})
        self._advance_commit()
        return self._broadcast_append()

    def handle_request_vote(self, rpc: RequestVote) -> list[tuple[int, Any]]:
        if rpc.term < self.current_term:
            return [(rpc.candidate_id,
                     RequestVoteReply(self.current_term, False, self.id))]
        if rpc.term > self.current_term:
            self._become_follower(rpc.term)
        # Election restriction: candidate log at least as up-to-date.
        up_to_date = (rpc.last_log_term > self.last_term or
                      (rpc.last_log_term == self.last_term and
                       rpc.last_log_index >= self.last_index))
        grant = up_to_date and self.voted_for in (None, rpc.candidate_id)
        if grant:
            self.voted_for = rpc.candidate_id
            self._reset_election_timer()
            self._persist()
        return [(rpc.candidate_id,
                 RequestVoteReply(self.current_term, grant, self.id))]

    def handle_vote_reply(self, rpc: RequestVoteReply) -> list[tuple[int, Any]]:
        if rpc.term > self.current_term:
            self._become_follower(rpc.term)
            return []
        if self.role != Role.CANDIDATE or rpc.term != self.current_term:
            return []
        if rpc.vote_granted:
            self.votes_received.add(rpc.voter_id)
            if len(self.votes_received) > (len(self.peers) + 1) // 2:
                return self._become_leader()
        return []

    # -- replication ------------------------------------------------------------
    def _append_local(self, command: dict) -> Entry:
        e = Entry(self.current_term, self.last_index + 1, command)
        self.log.append(e)
        self._persist()
        return e

    def propose(self, command: dict) -> Optional[int]:
        """Leader only. Returns log index, or None if not leader."""
        if self.role != Role.LEADER:
            return None
        idx = self._append_local(command).index
        self._advance_commit()
        return idx

    def _broadcast_append(self, read_ctx: Optional[int] = None) -> list[tuple[int, Any]]:
        out = []
        for p in self.peers:
            out.append((p, self._append_for(p, read_ctx)))
        return out

    def _append_for(self, peer: int, read_ctx: Optional[int] = None):
        nxt = self.next_index.get(peer, self.last_index + 1)
        if nxt <= self.snapshot_index:
            return InstallSnapshot(self.current_term, self.id,
                                   self.snapshot_index, self.snapshot_term,
                                   self.sm.snapshot())
        prev = nxt - 1
        entries = self.log[nxt - self.snapshot_index:]
        return AppendEntries(self.current_term, self.id, prev,
                             self._term_at(prev) or 0, entries,
                             self.commit_index, read_ctx)

    def handle_append_entries(self, rpc: AppendEntries) -> list[tuple[int, Any]]:
        def reply(success, **kw):
            return [(rpc.leader_id, AppendEntriesReply(
                self.current_term, success, self.id, read_ctx=rpc.read_ctx, **kw))]

        if rpc.term < self.current_term:
            return reply(False)
        # Valid leader for this term.
        self._become_follower(rpc.term)
        self.leader_id = rpc.leader_id
        self._reset_election_timer()

        if rpc.prev_log_index > self.last_index:
            return reply(False, x_len=self.last_index + 1)
        prev_term = self._term_at(rpc.prev_log_index)
        if prev_term is None:
            # prev is inside our snapshot; entries at/below snapshot are dupes.
            entries = [e for e in rpc.entries if e.index > self.snapshot_index]
            return self._merge_entries(rpc, entries, reply)
        if prev_term != rpc.prev_log_term:
            # Conflict hint: first index of the conflicting term.
            x_index = rpc.prev_log_index
            while x_index > self.snapshot_index + 1 and \
                    self._term_at(x_index - 1) == prev_term:
                x_index -= 1
            return reply(False, x_term=prev_term, x_index=x_index)
        return self._merge_entries(rpc, rpc.entries, reply)

    def _merge_entries(self, rpc, entries, reply):
        for e in entries:
            existing = self._entry_at(e.index)
            if existing is not None and existing.term != e.term:
                # Truncate conflicting suffix (never below commit/snapshot).
                cut = e.index - self.snapshot_index
                assert e.index > self.commit_index, "truncating committed entry!"
                del self.log[cut:]
                existing = None
            if existing is None:
                self.log.append(Entry(e.term, e.index, dict(e.command)))
        if rpc.leader_commit > self.commit_index:
            self.commit_index = min(rpc.leader_commit, self.last_index)
            self._apply_committed()
        self._persist()
        self._maybe_snapshot()
        return reply(True, match_index=self.last_index)

    def handle_append_reply(self, rpc: AppendEntriesReply) -> list[tuple[int, Any]]:
        if rpc.term > self.current_term:
            self._become_follower(rpc.term)
            return []
        if self.role != Role.LEADER or rpc.term != self.current_term:
            return []
        out: list[tuple[int, Any]] = []
        if rpc.read_ctx is not None and rpc.read_ctx in self._pending_reads:
            pr = self._pending_reads[rpc.read_ctx]
            pr["acks"].add(rpc.follower_id)
            self._try_finish_read(rpc.read_ctx)
        if rpc.success:
            if rpc.match_index > self.match_index.get(rpc.follower_id, 0):
                self.match_index[rpc.follower_id] = rpc.match_index
                self.next_index[rpc.follower_id] = rpc.match_index + 1
                if self._advance_commit():
                    out += self._broadcast_append()  # push new commit promptly
        else:
            nxt = self.next_index.get(rpc.follower_id, self.last_index + 1)
            if rpc.x_len > 0:
                nxt = rpc.x_len
            elif rpc.x_term > 0:
                # If leader has entries of x_term, jump past its last one.
                last_of_term = [e.index for e in self.log if e.term == rpc.x_term]
                nxt = (max(last_of_term) + 1) if last_of_term else rpc.x_index
            else:
                nxt -= 1
            self.next_index[rpc.follower_id] = max(1, min(nxt, self.last_index + 1))
            out.append((rpc.follower_id, self._append_for(rpc.follower_id)))
        return out

    def _advance_commit(self) -> bool:
        """Figure-8 rule: only current-term entries commit by counting."""
        majority = (len(self.peers) + 1) // 2 + 1
        for n in range(self.last_index, self.commit_index, -1):
            e = self._entry_at(n)
            if e is None or e.term != self.current_term:
                continue
            count = 1 + sum(1 for p in self.peers
                            if self.match_index.get(p, 0) >= n)
            if count >= majority:
                self.commit_index = n
                self._apply_committed()
                self._maybe_snapshot()
                return True
        return False

    def _apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            e = self._entry_at(self.last_applied)
            if e is not None:
                self.results[e.index] = self.sm.apply(e)
        for ctx in list(self._pending_reads):
            self._try_finish_read(ctx)

    # -- snapshots ----------------------------------------------------------------
    def _maybe_snapshot(self):
        if self.last_applied - self.snapshot_index >= self.snapshot_threshold:
            self.take_snapshot()

    def take_snapshot(self):
        if self.last_applied <= self.snapshot_index:
            return
        term = self._term_at(self.last_applied) or self.snapshot_term
        keep = [e for e in self.log if e.index > self.last_applied]
        self.snapshot_index = self.last_applied
        self.snapshot_term = term
        self._snapshot_state = self.sm.snapshot()
        self.log = [Entry(term, self.snapshot_index, {"op": "noop"})] + keep
        self._persist()

    def handle_install_snapshot(self, rpc: InstallSnapshot) -> list[tuple[int, Any]]:
        if rpc.term < self.current_term:
            return [(rpc.leader_id, InstallSnapshotReply(self.current_term, self.id))]
        self._become_follower(rpc.term)
        self.leader_id = rpc.leader_id
        self._reset_election_timer()
        if rpc.last_included_index <= self.snapshot_index:
            return [(rpc.leader_id, InstallSnapshotReply(self.current_term, self.id))]
        # Retain log suffix if it agrees with the snapshot boundary.
        boundary = self._entry_at(rpc.last_included_index)
        if boundary is not None and boundary.term == rpc.last_included_term:
            keep = [e for e in self.log if e.index > rpc.last_included_index]
        else:
            keep = []
        self.snapshot_index = rpc.last_included_index
        self.snapshot_term = rpc.last_included_term
        self.log = [Entry(rpc.last_included_term, rpc.last_included_index,
                          {"op": "noop"})] + keep
        self._snapshot_state = dict(rpc.state)
        self.sm.restore(rpc.state)
        self.commit_index = max(self.commit_index, rpc.last_included_index)
        self.last_applied = max(self.last_applied, rpc.last_included_index)
        self._persist()
        return [(rpc.leader_id, InstallSnapshotReply(self.current_term, self.id))]

    def handle_snapshot_reply(self, rpc: InstallSnapshotReply) -> list[tuple[int, Any]]:
        if rpc.term > self.current_term:
            self._become_follower(rpc.term)
            return []
        if self.role != Role.LEADER:
            return []
        self.match_index[rpc.follower_id] = max(
            self.match_index.get(rpc.follower_id, 0), self.snapshot_index)
        self.next_index[rpc.follower_id] = self.snapshot_index + 1
        self._advance_commit()
        return [(rpc.follower_id, self._append_for(rpc.follower_id))]

    # -- linearizable reads (ReadIndex) --------------------------------------------
    def start_read(self, key: str) -> Optional[tuple[int, list]]:
        """Returns (ctx, outgoing heartbeats) or None if not leader.
        Poll read_result(ctx): None until quorum-confirmed and applied."""
        if self.role != Role.LEADER:
            return None
        # Leader must have committed an entry in its term first.
        e = self._entry_at(self.commit_index)
        committed_in_term = bool(e and e.term == self.current_term) or \
            self.snapshot_term == self.current_term
        if not committed_in_term and self.peers:
            return None
        self._read_seq += 1
        ctx = self._read_seq
        self._pending_reads[ctx] = {
            "acks": {self.id}, "read_index": self.commit_index,
            "key": key, "done": False, "value": None,
        }
        out = self._broadcast_append(read_ctx=ctx)
        self._try_finish_read(ctx)
        return ctx, out

    def _try_finish_read(self, ctx: int):
        pr = self._pending_reads.get(ctx)
        if not pr or pr["done"]:
            return
        majority = (len(self.peers) + 1) // 2 + 1
        if len(pr["acks"]) >= majority and self.last_applied >= pr["read_index"]:
            pr["done"] = True
            pr["value"] = self.sm.data.get(pr["key"])

    def read_result(self, ctx: int):
        pr = self._pending_reads.get(ctx)
        if pr and pr["done"]:
            return True, pr["value"]
        return False, None

    # -- dispatch ---------------------------------------------------------------------
    def handle(self, rpc) -> list[tuple[int, Any]]:
        if isinstance(rpc, RequestVote):
            return self.handle_request_vote(rpc)
        if isinstance(rpc, RequestVoteReply):
            return self.handle_vote_reply(rpc)
        if isinstance(rpc, AppendEntries):
            return self.handle_append_entries(rpc)
        if isinstance(rpc, AppendEntriesReply):
            return self.handle_append_reply(rpc)
        if isinstance(rpc, InstallSnapshot):
            return self.handle_install_snapshot(rpc)
        if isinstance(rpc, InstallSnapshotReply):
            return self.handle_snapshot_reply(rpc)
        raise TypeError(type(rpc))
