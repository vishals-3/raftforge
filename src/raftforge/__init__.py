"""raftforge: Raft consensus + linearizable KV, deterministic simulator."""
from .raft import Node, Role, KVStateMachine
from .sim import Cluster

__all__ = ["Node", "Role", "KVStateMachine", "Cluster"]
