#!/usr/bin/env python3
"""raft_snapshot - Raft log compaction via snapshots (InstallSnapshot RPC).

Usage: python raft_snapshot.py [--demo]
"""
import sys, json, hashlib, time

class Snapshot:
    def __init__(self, last_index, last_term, state, chunks=None):
        self.last_index = last_index
        self.last_term = last_term
        self.state = state  # serialized state machine
        self.checksum = hashlib.sha256(json.dumps(state, sort_keys=True).encode()).hexdigest()[:16]
        if chunks is None:
            data = json.dumps(state).encode()
            self.chunks = [data[i:i+64] for i in range(0, len(data), 64)]
        else:
            self.chunks = chunks

    def __repr__(self):
        return f"Snapshot(idx={self.last_index}, term={self.last_term}, chunks={len(self.chunks)}, cksum={self.checksum})"

class LogEntry:
    def __init__(self, term, index, command):
        self.term = term; self.index = index; self.command = command
    def __repr__(self):
        return f"[{self.index}:T{self.term}] {self.command}"

class RaftNode:
    def __init__(self, node_id, snapshot_threshold=10):
        self.id = node_id
        self.log = []
        self.state = {}  # KV state machine
        self.commit_index = 0
        self.last_applied = 0
        self.snapshot = None
        self.snapshot_threshold = snapshot_threshold
        self.current_term = 0

    def append_entry(self, term, command):
        self.current_term = max(self.current_term, term)
        idx = (self.snapshot.last_index if self.snapshot else 0) + len(self.log) + 1
        self.log.append(LogEntry(term, idx, command))
        return idx

    def apply_to(self, index):
        base = self.snapshot.last_index if self.snapshot else 0
        while self.last_applied < index:
            self.last_applied += 1
            log_idx = self.last_applied - base - 1
            if 0 <= log_idx < len(self.log):
                entry = self.log[log_idx]
                self._apply_command(entry.command)
        self.commit_index = max(self.commit_index, index)

    def _apply_command(self, cmd):
        if cmd.startswith("SET "):
            parts = cmd.split(" ", 2)
            if len(parts) == 3:
                self.state[parts[1]] = parts[2]
        elif cmd.startswith("DEL "):
            key = cmd.split(" ", 1)[1]
            self.state.pop(key, None)

    def maybe_snapshot(self):
        if len(self.log) >= self.snapshot_threshold:
            last_entry = self.log[-1]
            self.snapshot = Snapshot(last_entry.index, last_entry.term, dict(self.state))
            self.log = []  # Compact log
            return self.snapshot
        return None

    def install_snapshot(self, snapshot):
        """InstallSnapshot RPC handler."""
        if self.snapshot and snapshot.last_index <= self.snapshot.last_index:
            return False  # Stale
        self.snapshot = snapshot
        self.state = dict(snapshot.state)
        self.last_applied = snapshot.last_index
        self.commit_index = max(self.commit_index, snapshot.last_index)
        # Discard log entries covered by snapshot
        self.log = [e for e in self.log if e.index > snapshot.last_index]
        return True

    def status(self):
        base = self.snapshot.last_index if self.snapshot else 0
        return {
            "id": self.id,
            "log_size": len(self.log),
            "snapshot": str(self.snapshot) if self.snapshot else "None",
            "state_keys": len(self.state),
            "commit": self.commit_index,
            "applied": self.last_applied,
            "first_log_idx": self.log[0].index if self.log else base,
        }

def main():
    print("=== Raft Snapshot / Log Compaction ===\n")
    leader = RaftNode("leader", snapshot_threshold=5)
    follower = RaftNode("follower", snapshot_threshold=5)

    # Leader processes commands
    print("Leader appending entries:")
    for i in range(12):
        term = 1 + i // 4
        cmd = f"SET key{i} value{i}"
        idx = leader.append_entry(term, cmd)
        leader.apply_to(idx)
        print(f"  {cmd} -> idx={idx}")

    print(f"\nLeader state: {leader.state}")
    print(f"Leader log size: {len(leader.log)}")

    # Trigger snapshot
    snap = leader.maybe_snapshot()
    print(f"\nSnapshot taken: {snap}")
    print(f"Leader log after compaction: {len(leader.log)} entries")

    # More entries after snapshot
    for i in range(12, 15):
        idx = leader.append_entry(4, f"SET key{i} value{i}")
        leader.apply_to(idx)

    print(f"Leader log now: {len(leader.log)} entries")
    print(f"Leader status: {leader.status()}")

    # Follower is behind — needs snapshot
    print(f"\n--- Installing snapshot on follower ---")
    print(f"Follower before: {follower.status()}")

    # Simulate chunked transfer
    print(f"Transferring {len(snap.chunks)} chunks...")
    received = []
    for i, chunk in enumerate(snap.chunks):
        received.append(chunk)
        print(f"  Chunk {i+1}/{len(snap.chunks)}: {len(chunk)} bytes")

    # Reconstruct and install
    result = follower.install_snapshot(snap)
    print(f"Install result: {'OK' if result else 'REJECTED'}")
    print(f"Follower after: {follower.status()}")
    print(f"Follower state: {follower.state}")

    # Follower can now receive new entries
    for i in range(12, 15):
        idx = follower.append_entry(4, f"SET key{i} value{i}")
        follower.apply_to(idx)
    print(f"\nFollower caught up: {follower.status()}")
    print(f"States match: {'✓' if leader.state == follower.state else '✗'}")

if __name__ == "__main__":
    main()
