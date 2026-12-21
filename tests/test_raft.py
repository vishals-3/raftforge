import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from raftforge import Cluster, Role  # noqa: E402


class TestRaft(unittest.TestCase):
    def test_election_and_replication(self):
        c = Cluster(5, seed=1)
        leader = c.wait_leader()
        for i in range(20):
            self.assertEqual(c.put(f"k{i}", i), i)
        c.step(30)
        for node in c.nodes.values():
            self.assertEqual(node.sm.data, {f"k{i}": i for i in range(20)})
        c.check_invariants()

    def test_cas_and_linearizable_read(self):
        c = Cluster(3, seed=2)
        c.wait_leader()
        self.assertEqual(c.put("acct", 100), 100)
        self.assertTrue(c.cas("acct", 100, 80))
        self.assertFalse(c.cas("acct", 100, 0))  # stale expect loses
        self.assertEqual(c.linearizable_get("acct"), 80)
        c.check_invariants()

    def test_minority_partition_cannot_commit(self):
        c = Cluster(5, seed=3)
        leader = c.wait_leader()
        c.put("before", 1)
        others = [i for i in range(5) if i != leader.id]
        # Isolate the leader with one follower (minority of 2/5).
        c.partition([{leader.id, others[0]}, set(others[1:])])
        idx = leader.propose({"op": "put", "key": "minority", "value": 2})
        c._send(leader.id, leader._broadcast_append())
        c.step(80)
        self.assertLess(leader.last_applied, idx,
                        "minority leader must not commit")
        # Majority side elects a new leader and keeps serving.
        c.run_until(lambda: any(
            c.nodes[i].role == Role.LEADER for i in others[1:]), 300)
        new_leader = max((c.nodes[i] for i in others[1:]),
                         key=lambda n: n.current_term)
        self.assertGreater(new_leader.current_term, leader.current_term)
        c.heal()
        c.step(60)
        # After heal, exactly one history survives; committed data intact.
        self.assertEqual(c.linearizable_get("before"), 1)
        c.check_invariants()

    def test_leader_crash_preserves_committed(self):
        c = Cluster(5, seed=4)
        leader = c.wait_leader()
        for i in range(10):
            c.put(f"k{i}", i * 10)
        c.crash(leader.id)
        new = c.wait_leader()
        self.assertNotEqual(new.id, leader.id)
        for i in range(10):
            self.assertEqual(c.linearizable_get(f"k{i}"), i * 10)
        c.check_invariants()

    def test_snapshot_catchup_lagging_follower(self):
        c = Cluster(3, seed=5, snapshot_threshold=25)
        leader = c.wait_leader()
        lagger = next(i for i in range(3) if i != leader.id)
        c.crash(lagger)
        for i in range(80):
            c.put(f"k{i}", i)
        self.assertGreater(leader.snapshot_index, 0, "leader should compact")
        c.restart(lagger)
        ok = c.run_until(
            lambda: c.nodes[lagger].sm.data.get("k79") == 79, 500)
        self.assertTrue(ok, "lagger did not catch up via snapshot+log")
        c.check_invariants()

    def test_persistence_restart_recovers_hard_state(self):
        with tempfile.TemporaryDirectory() as d:
            c = Cluster(3, seed=6, persist_dir=d)
            leader = c.wait_leader()
            for i in range(15):
                c.put(f"k{i}", i)
            c.step(30)  # let commit propagate to followers
            victim = next(i for i in range(3) if i != leader.id)
            term_before = c.nodes[victim].current_term
            c.crash(victim)
            c.restart(victim)
            node = c.nodes[victim]
            self.assertEqual(node.current_term, term_before)
            self.assertEqual(node.sm.data.get("k14"), 14)
            c.step(40)
            c.check_invariants()

    def test_chaos_drops_and_partitions(self):
        c = Cluster(5, seed=42, drop_rate=0.1, max_delay=4,
                    snapshot_threshold=50)
        c.wait_leader()
        committed = {}
        for round_ in range(6):
            if round_ == 2:
                c.partition([{0, 1}, {2, 3, 4}])
            if round_ == 4:
                c.heal()
            for i in range(10):
                key = f"r{round_}k{i}"
                result = c.propose({"op": "put", "key": key, "value": i},
                                   max_ticks=300)
                if result is not None:
                    committed[key] = i
            c.step(20)
        c.heal()
        c.step(100)
        # Every acknowledged write is readable afterwards (linearizability
        # spot-check) and invariants held throughout.
        for key, value in committed.items():
            self.assertEqual(c.linearizable_get(key), value)
        c.check_invariants()
        self.assertGreater(len(committed), 30)

    def test_single_node(self):
        c = Cluster(1, seed=8)
        c.wait_leader()
        self.assertEqual(c.put("solo", 1), 1)
        self.assertEqual(c.linearizable_get("solo"), 1)


if __name__ == "__main__":
    unittest.main()
