"""Benchmarks in simulated ticks (1 tick ~ 1 network hop in the sim).
Run: PYTHONPATH=src python3 bench/bench.py"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from raftforge import Cluster  # noqa: E402


def main():
    for n in (3, 5):
        c = Cluster(n, seed=11)
        t0 = c.now
        leader = c.wait_leader()
        print(f"n={n} election+noop commit: {c.now - t0} ticks")

        # Pipelined proposals: append all, then drive to commit.
        start_tick, start_wall = c.now, time.time()
        idxs = [leader.propose({"op": "put", "key": f"k{i}", "value": i})
                for i in range(2000)]
        c._send(leader.id, leader._broadcast_append())
        c.run_until(lambda: leader.last_applied >= idxs[-1], 5000)
        ticks = c.now - start_tick
        wall = time.time() - start_wall
        print(f"n={n} 2000 pipelined puts committed in {ticks} ticks "
              f"({2000 / max(ticks,1):.0f} ops/tick, {2000/wall:,.0f} ops/s wall, sim)")

        # Sequential propose latency (round trip to commit).
        lat = []
        for i in range(100):
            t = c.now
            c.put(f"seq{i}", i)
            lat.append(c.now - t)
        lat.sort()
        print(f"n={n} sequential put latency ticks: p50={lat[50]} p95={lat[95]}")

        lat = []
        for i in range(100):
            t = c.now
            c.linearizable_get(f"seq{i}")
            lat.append(c.now - t)
        lat.sort()
        print(f"n={n} ReadIndex get latency ticks: p50={lat[50]} p95={lat[95]}")
        c.check_invariants()

    # Snapshot catch-up: follower down for 500 writes, then rejoins.
    c = Cluster(3, seed=12, snapshot_threshold=100)
    leader = c.wait_leader()
    lagger = next(i for i in range(3) if i != leader.id)
    c.crash(lagger)
    for i in range(500):
        c.put(f"k{i}", i)
    c.restart(lagger)
    t = c.now
    c.run_until(lambda: c.nodes[lagger].sm.data.get("k499") == 499, 2000)
    print(f"snapshot catch-up after 500 missed writes: {c.now - t} ticks "
          f"(leader snapshot_index={leader.snapshot_index})")
    c.check_invariants()


if __name__ == "__main__":
    main()
