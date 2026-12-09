import os
import time
import random
import threading
import logging
import requests
from flask import Flask, request, jsonify, render_template

# Suppress verbose Flask/Werkzeug HTTP request logs so Raft logs stay clean
log = logging.getLogger('werkzeug')
log.setLevel(logging.ERROR)

app = Flask(__name__)

# --- Node Configuration from Environment ---
NODE_ID = os.environ.get("NODE_ID", "node1")
PEERS = [p.strip() for p in os.environ.get("PEERS", "").split(",") if p.strip()]
ALL_NODES = sorted([NODE_ID] + PEERS)
QUORUM = (len(ALL_NODES) // 2) + 1  # For 5 nodes, quorum = 3

# --- Raft Constants ---
FOLLOWER = "FOLLOWER"
CANDIDATE = "CANDIDATE"
LEADER = "LEADER"

HEARTBEAT_INTERVAL = 0.5     # Leaders send AppendEntries every 500ms
ELECTION_TIMEOUT_MIN = 2.0   # Randomized timeout between 2.0s and 3.5s
ELECTION_TIMEOUT_MAX = 3.5
SNAPSHOT_THRESHOLD = 5       # Auto-snapshot suggestion threshold (or manual trigger)


class RaftNode:
    def __init__(self):
        self.lock = threading.RLock()

        # Persistent state on all servers (in-memory for lab simplicity)
        self.current_term = 0
        self.voted_for = None
        # Log entries are dicts: {"index": int, "term": int, "key": str, "value": str}
        # Note: With snapshotting, log entries start at index = last_included_index + 1
        self.log = []

        # Snapshotting / Log Compaction state
        self.last_included_index = 0
        self.last_included_term = 0
        self.snapshot_data = {}

        # Volatile state on all servers
        self.commit_index = 0
        self.last_applied = 0
        self.state = FOLLOWER
        self.leader_id = None
        self.kv_store = {}  # State machine: stores committed key-value pairs

        # Volatile state on leaders (reinitialized after election)
        self.next_index = {peer: 1 for peer in PEERS}
        self.match_index = {peer: 0 for peer in PEERS}

        # Interactive Chaos / Fault-Injection state (for Lab UI)
        self.is_paused = False            # Simulates a crashed/stopped node
        self.blocked_peers = set()        # Simulates asymmetric/symmetric network partitions

        # Election timer tracking
        self.last_heartbeat = time.time()
        self.election_timeout = self._random_timeout()

        # Start background threads
        threading.Thread(target=self._election_loop, daemon=True).start()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()

    def _random_timeout(self):
        return random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)

    def _reset_election_timer(self):
        self.last_heartbeat = time.time()
        self.election_timeout = self._random_timeout()

    def _get_entry(self, index):
        """Retrieves log entry by 1-based Raft index, accounting for compacted snapshot prefix."""
        if index <= self.last_included_index:
            return None
        array_pos = index - self.last_included_index - 1
        if 0 <= array_pos < len(self.log):
            return self.log[array_pos]
        return None

    def _get_term_at(self, index):
        """Returns the term of the entry at `index` (from snapshot metadata or active log)."""
        if index == 0:
            return 0
        if index == self.last_included_index:
            return self.last_included_term
        entry = self._get_entry(index)
        return entry["term"] if entry else -1

    def _last_log_info(self):
        """Returns (last_log_index, last_log_term) across snapshot + active log."""
        if not self.log:
            return self.last_included_index, self.last_included_term
        last = self.log[-1]
        return last["index"], last["term"]

    def _apply_committed_entries(self):
        """Applies all entries between last_applied and commit_index to the KV state machine."""
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self._get_entry(self.last_applied)
            if entry:
                self.kv_store[entry["key"]] = entry["value"]
                print(f"[{NODE_ID}] APPLIED index={entry['index']} ({entry['key']}={entry['value']})")

    # =========================================================================
    # LOG COMPACTION / SNAPSHOTTING LOGIC
    # =========================================================================
    def take_snapshot(self):
        """Compacts all committed log entries up to commit_index into a state snapshot."""
        with self.lock:
            if self.commit_index <= self.last_included_index:
                return False, "Nothing new to snapshot (commit_index <= last_included_index)."

            snap_index = self.commit_index
            snap_term = self._get_term_at(snap_index)

            # Trim log entries up to snap_index
            cut_pos = snap_index - self.last_included_index
            self.log = self.log[cut_pos:]
            self.last_included_index = snap_index
            self.last_included_term = snap_term
            self.snapshot_data = dict(self.kv_store)

            print(f"[{NODE_ID}] SNAPSHOT CREATED at index={snap_index}, term={snap_term}")
            return True, f"Compacted log through index {snap_index}."

    # =========================================================================
    # LEADER ELECTION LOGIC
    # =========================================================================
    def _election_loop(self):
        while True:
            time.sleep(0.1)
            with self.lock:
                if self.is_paused or self.state == LEADER:
                    continue
                if time.time() - self.last_heartbeat >= self.election_timeout:
                    self._start_election()

    def _start_election(self):
        """Transitions to CANDIDATE, increments term, votes for self, and requests votes."""
        self.state = CANDIDATE
        self.current_term += 1
        self.voted_for = NODE_ID
        self.leader_id = None
        self._reset_election_timer()

        term_started = self.current_term
        last_idx, last_term = self._last_log_info()
        print(f"[{NODE_ID}] Starting election for Term {term_started}")

        votes_received = 1  # Vote for self

        def ask_vote(peer):
            nonlocal votes_received
            with self.lock:
                if self.is_paused or peer in self.blocked_peers:
                    return

            try:
                resp = requests.post(
                    f"http://{peer}:5000/rpc/request_vote",
                    json={
                        "term": term_started,
                        "candidate_id": NODE_ID,
                        "last_log_index": last_idx,
                        "last_log_term": last_term
                    },
                    timeout=0.4
                ).json()

                if resp.get("ignored"):
                    return

                with self.lock:
                    if self.is_paused:
                        return
                    if resp["term"] > self.current_term:
                        self.current_term = resp["term"]
                        self.state = FOLLOWER
                        self.voted_for = None
                        self._reset_election_timer()
                        return

                    if self.state == CANDIDATE and self.current_term == term_started:
                        if resp["vote_granted"]:
                            votes_received += 1
                            if votes_received >= QUORUM:
                                self._become_leader()
            except requests.RequestException:
                pass

        for peer in PEERS:
            threading.Thread(target=ask_vote, args=(peer,), daemon=True).start()

    def _become_leader(self):
        """Initializes leader volatile state and sends immediate heartbeats."""
        if self.state == LEADER:
            return
        self.state = LEADER
        self.leader_id = NODE_ID
        last_idx, _ = self._last_log_info()
        for peer in PEERS:
            self.next_index[peer] = last_idx + 1
            self.match_index[peer] = 0
        print(f"[{NODE_ID}] *** BECAME LEADER FOR TERM {self.current_term} ***")
        self._send_heartbeats()

    # =========================================================================
    # LOG REPLICATION, HEARTBEATS & INSTALL_SNAPSHOT
    # =========================================================================
    def _heartbeat_loop(self):
        while True:
            time.sleep(HEARTBEAT_INTERVAL)
            with self.lock:
                if not self.is_paused and self.state == LEADER:
                    self._send_heartbeats()

    def _send_heartbeats(self):
        for peer in PEERS:
            threading.Thread(target=self._replicate_to_peer, args=(peer,), daemon=True).start()

    def _replicate_to_peer(self, peer):
        with self.lock:
            if self.is_paused or self.state != LEADER or peer in self.blocked_peers:
                return

            next_idx = self.next_index[peer]

            # If follower lags behind our compacted snapshot, send InstallSnapshot RPC instead!
            if next_idx <= self.last_included_index:
                snap_payload = {
                    "term": self.current_term,
                    "leader_id": NODE_ID,
                    "last_included_index": self.last_included_index,
                    "last_included_term": self.last_included_term,
                    "snapshot_data": self.snapshot_data
                }
                mode = "SNAPSHOT"
            else:
                prev_log_index = next_idx - 1
                prev_log_term = self._get_term_at(prev_log_index)
                start_pos = next_idx - self.last_included_index - 1
                entries = self.log[start_pos:]
                payload = {
                    "term": self.current_term,
                    "leader_id": NODE_ID,
                    "prev_log_index": prev_log_index,
                    "prev_log_term": prev_log_term,
                    "entries": entries,
                    "leader_commit": self.commit_index
                }
                mode = "APPEND"

        try:
            if mode == "SNAPSHOT":
                resp = requests.post(
                    f"http://{peer}:5000/rpc/install_snapshot",
                    json=snap_payload,
                    timeout=0.4
                ).json()
                if resp.get("ignored"):
                    return
                with self.lock:
                    if resp["term"] > self.current_term:
                        self.current_term = resp["term"]
                        self.state = FOLLOWER
                        self.voted_for = None
                        self._reset_election_timer()
                        return
                    if self.state == LEADER and snap_payload["term"] == self.current_term:
                        self.match_index[peer] = snap_payload["last_included_index"]
                        self.next_index[peer] = snap_payload["last_included_index"] + 1
                        self._advance_commit_index()
            else:
                resp = requests.post(
                    f"http://{peer}:5000/rpc/append_entries",
                    json=payload,
                    timeout=0.4
                ).json()
                if resp.get("ignored"):
                    return
                with self.lock:
                    if resp["term"] > self.current_term:
                        self.current_term = resp["term"]
                        self.state = FOLLOWER
                        self.voted_for = None
                        self._reset_election_timer()
                        return

                    if self.state != LEADER or payload["term"] != self.current_term:
                        return

                    if resp["success"]:
                        if entries:
                            self.match_index[peer] = entries[-1]["index"]
                            self.next_index[peer] = self.match_index[peer] + 1
                            self._advance_commit_index()
                    else:
                        # Decrement next_index to backtrack and find matching log prefix
                        self.next_index[peer] = max(1, self.next_index[peer] - 1)
        except requests.RequestException:
            pass

    def _advance_commit_index(self):
        """Advances commit_index if a majority of nodes have replicated an entry from current_term."""
        last_idx, _ = self._last_log_info()
        for n in range(self.commit_index + 1, last_idx + 1):
            if self._get_term_at(n) != self.current_term:
                continue
            replicated_count = 1  # Count self (leader)
            for peer in PEERS:
                if self.match_index[peer] >= n:
                    replicated_count += 1
            if replicated_count >= QUORUM:
                self.commit_index = n
                self._apply_committed_entries()


raft = RaftNode()

# =============================================================================
# RAFT RPC ENDPOINTS
# =============================================================================
@app.route("/rpc/request_vote", methods=["POST"])
def rpc_request_vote():
    data = request.json
    with raft.lock:
        candidate_id = data["candidate_id"]
        if raft.is_paused or candidate_id in raft.blocked_peers:
            return jsonify({"ignored": True}), 503

        term = data["term"]
        cand_last_idx = data["last_log_index"]
        cand_last_term = data["last_log_term"]

        if term > raft.current_term:
            raft.current_term = term
            raft.state = FOLLOWER
            raft.voted_for = None

        vote_granted = False
        if term == raft.current_term:
            my_last_idx, my_last_term = raft._last_log_info()
            log_ok = (cand_last_term > my_last_term) or (
                cand_last_term == my_last_term and cand_last_idx >= my_last_idx
            )
            if (raft.voted_for is None or raft.voted_for == candidate_id) and log_ok:
                raft.voted_for = candidate_id
                vote_granted = True
                raft._reset_election_timer()
                print(f"[{NODE_ID}] Voted for {candidate_id} in Term {term}")

        return jsonify({"term": raft.current_term, "vote_granted": vote_granted})


@app.route("/rpc/append_entries", methods=["POST"])
def rpc_append_entries():
    data = request.json
    with raft.lock:
        leader_id = data["leader_id"]
        if raft.is_paused or leader_id in raft.blocked_peers:
            return jsonify({"ignored": True}), 503

        term = data["term"]
        prev_log_index = data["prev_log_index"]
        prev_log_term = data["prev_log_term"]
        entries = data["entries"]
        leader_commit = data["leader_commit"]

        if term < raft.current_term:
            return jsonify({"term": raft.current_term, "success": False})

        if term > raft.current_term or raft.state != FOLLOWER:
            raft.current_term = term
            raft.state = FOLLOWER
            raft.voted_for = None

        raft.leader_id = leader_id
        raft._reset_election_timer()

        # Consistency check against snapshot or active log
        if prev_log_index > 0:
            if prev_log_index < raft.last_included_index:
                # Already committed in snapshot
                return jsonify({"term": raft.current_term, "success": True})
            local_prev_term = raft._get_term_at(prev_log_index)
            if local_prev_term != prev_log_term:
                return jsonify({"term": raft.current_term, "success": False})

        # Append new entries and overwrite any conflicting entries
        for entry in entries:
            idx = entry["index"]
            if idx <= raft.last_included_index:
                continue
            existing = raft._get_entry(idx)
            if existing is not None:
                if existing["term"] != entry["term"]:
                    cut_pos = idx - raft.last_included_index - 1
                    raft.log = raft.log[:cut_pos]
                    raft.log.append(entry)
            else:
                raft.log.append(entry)

        last_idx, _ = raft._last_log_info()
        if leader_commit > raft.commit_index:
            raft.commit_index = min(leader_commit, last_idx)
            raft._apply_committed_entries()

        return jsonify({"term": raft.current_term, "success": True})


@app.route("/rpc/install_snapshot", methods=["POST"])
def rpc_install_snapshot():
    """Handles InstallSnapshot RPC from leader when follower is behind compacted log."""
    data = request.json
    with raft.lock:
        leader_id = data["leader_id"]
        if raft.is_paused or leader_id in raft.blocked_peers:
            return jsonify({"ignored": True}), 503

        term = data["term"]
        if term < raft.current_term:
            return jsonify({"term": raft.current_term})

        if term > raft.current_term or raft.state != FOLLOWER:
            raft.current_term = term
            raft.state = FOLLOWER
            raft.voted_for = None

        raft.leader_id = leader_id
        raft._reset_election_timer()

        snap_idx = data["last_included_index"]
        snap_term = data["last_included_term"]

        if snap_idx > raft.last_included_index:
            # Discard any log entries covered by the snapshot
            raft.log = [e for e in raft.log if e["index"] > snap_idx]
            raft.last_included_index = snap_idx
            raft.last_included_term = snap_term
            raft.snapshot_data = dict(data["snapshot_data"])
            raft.kv_store = dict(data["snapshot_data"])
            raft.commit_index = max(raft.commit_index, snap_idx)
            raft.last_applied = max(raft.last_applied, snap_idx)
            print(f"[{NODE_ID}] INSTALLED SNAPSHOT up to index={snap_idx}, term={snap_term}")

        return jsonify({"term": raft.current_term})


# =============================================================================
# CHAOS / FAULT-INJECTION & SNAPSHOT CONTROL ENDPOINTS
# =============================================================================
@app.route("/chaos/toggle_pause", methods=["POST"])
def chaos_toggle_pause():
    """Simulates stopping/restarting this node from the Web UI."""
    with raft.lock:
        raft.is_paused = not raft.is_paused
        if raft.is_paused:
            raft.state = FOLLOWER
            raft.leader_id = None
            print(f"[{NODE_ID}] [CHAOS] Node PAUSED (simulated crash)")
        else:
            raft._reset_election_timer()
            print(f"[{NODE_ID}] [CHAOS] Node RESUMED")
        return jsonify({"node_id": NODE_ID, "is_paused": raft.is_paused})


@app.route("/chaos/partition", methods=["POST"])
def chaos_partition():
    """Sets symmetric network block rules across the cluster for easy UI partitioning."""
    data = request.json
    action = data.get("action")  # "isolate_minority" or "heal"
    minority = ["node1", "node2"]
    majority = ["node3", "node4", "node5"]

    for node in ALL_NODES:
        blocked = []
        if action == "isolate_minority":
            blocked = majority if node in minority else minority
        try:
            requests.post(
                f"http://{node}:5000/chaos/set_blocks",
                json={"blocked_peers": blocked},
                timeout=0.4
            )
        except requests.RequestException:
            pass

    return jsonify({"status": "ok", "action": action})


@app.route("/chaos/set_blocks", methods=["POST"])
def chaos_set_blocks():
    data = request.json
    with raft.lock:
        raft.blocked_peers = set(data.get("blocked_peers", []))
        print(f"[{NODE_ID}] [CHAOS] Blocked peers updated: {sorted(list(raft.blocked_peers))}")
        return jsonify({"node_id": NODE_ID, "blocked_peers": sorted(list(raft.blocked_peers))})


@app.route("/client/snapshot", methods=["POST"])
def client_snapshot():
    ok, msg = raft.take_snapshot()
    if ok:
        return jsonify({"status": "compacted", "message": msg})
    return jsonify({"error": msg}), 400


# =============================================================================
# CLIENT & WEB DASHBOARD ENDPOINTS
# =============================================================================
@app.route("/status", methods=["GET"])
def get_status():
    with raft.lock:
        return jsonify({
            "node_id": NODE_ID,
            "state": "PAUSED (CRASHED)" if raft.is_paused else raft.state,
            "raw_state": raft.state,
            "is_paused": raft.is_paused,
            "blocked_peers": sorted(list(raft.blocked_peers)),
            "term": raft.current_term,
            "voted_for": raft.voted_for,
            "leader_id": raft.leader_id,
            "commit_index": raft.commit_index,
            "last_applied": raft.last_applied,
            "last_included_index": raft.last_included_index,
            "last_included_term": raft.last_included_term,
            "log": raft.log,
            "kv_store": raft.kv_store,
            "online": not raft.is_paused
        })


@app.route("/client/set", methods=["POST"])
def client_set():
    data = request.json
    key = data.get("key", "").strip()
    value = data.get("value", "").strip()

    if not key:
        return jsonify({"error": "Key cannot be empty"}), 400

    with raft.lock:
        if raft.is_paused:
            return jsonify({"error": f"{NODE_ID} is currently PAUSED."}), 400
        if raft.state != LEADER:
            return jsonify({
                "error": f"{NODE_ID} is a {raft.state}, not LEADER.",
                "leader_id": raft.leader_id
            }), 400

        last_idx, _ = raft._last_log_info()
        new_index = last_idx + 1
        entry = {
            "index": new_index,
            "term": raft.current_term,
            "key": key,
            "value": value
        }
        raft.log.append(entry)
        print(f"[{NODE_ID}] LEADER APPENDED index={new_index} ({key}={value}) in Term {raft.current_term}")
        raft._send_heartbeats()

    return jsonify({"status": "appended", "entry": entry})


@app.route("/cluster_status", methods=["GET"])
def cluster_status():
    cluster = {}
    for node in ALL_NODES:
        if node == NODE_ID:
            cluster[node] = get_status().get_json()
        else:
            try:
                resp = requests.get(f"http://{node}:5000/status", timeout=0.3).json()
                cluster[node] = resp
            except requests.RequestException:
                cluster[node] = {
                    "node_id": node,
                    "state": "OFFLINE / UNREACHABLE",
                    "raw_state": "OFFLINE",
                    "is_paused": True,
                    "blocked_peers": [],
                    "term": "-",
                    "commit_index": 0,
                    "last_applied": 0,
                    "last_included_index": 0,
                    "last_included_term": 0,
                    "log": [],
                    "kv_store": {},
                    "online": False
                }
    return jsonify({"viewer": NODE_ID, "nodes": cluster})


@app.route("/")
def index():
    return render_template("index.html", node_id=NODE_ID)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True)
