# Instructor Grading Rubric & Solution Key

## Grading Rubric (100 Points Total)

| Component | Criteria | Points |
| :--- | :--- | :---: |
| **Lab Execution & Observations** | Student demonstrates Use Cases 1–4 (screenshots/logs showing election, partition safety, and snapshot installation). | **20 pts** |
| **Exercise 1: Quorum Math** | Correctly identifies failure threshold ($F=2$) and explains majority quorum overlap + cost efficiency of odd vs. even cluster sizes. | **20 pts** |
| **Exercise 2: Split Votes** | Demonstrates livelock/repeated term increments under deterministic timeouts and explains symmetry breaking via randomization. | **20 pts** |
| **Exercise 3: Linearizable Reads** | Implements `GET /client/get/<key>`, identifies stale-read risk on partitioned leaders, and explains ReadIndex / Leader Leases. | **20 pts** |
| **Exercise 4: Disk Persistence** | Implements atomic JSON persistence (`write` + `os.replace`) and explains double-voting safety violation within the same term. | **20 pts** |

---

## Exercise Solutions

### Exercise 1: Quorum Failure Threshold
1. **Failure Threshold:** **3 nodes** must fail before the cluster loses availability. A 5-node cluster requires a majority quorum of $\lfloor 5/2 \rfloor + 1 = 3$ nodes, so it tolerates up to $F = 2$ simultaneous failures.
2. **Odd vs. Even Cluster Sizes:**
   * A **4-node** cluster requires a majority of $\lfloor 4/2 \rfloor + 1 = 3$ nodes, tolerating only $4 - 3 = 1$ failure.
   * A **5-node** cluster also requires a majority of $3$ nodes, tolerating $5 - 3 = 2$ failures.
   * Adding a 6th node raises the required quorum to $4$, which still only tolerates $6 - 4 = 2$ failures while increasing replication message overhead and latency. Thus, even-numbered clusters provide worse fault-tolerance-per-node than odd-numbered clusters.

---

### Exercise 2: Split Vote Analysis
1. **Observation:** When all followers have the exact same timeout (`2.0s`), they time out simultaneously when the leader stops, increment their term together, and each votes for itself. Nobody reaches 3 votes. They time out again simultaneously at `4.0s`, incrementing the term repeatedly without electing a leader (election livelock).
2. **Role of Randomization:** Randomized timeouts (`2.0s – 3.5s`) stagger when followers become candidates. The first node to time out broadcasts `RequestVote` RPCs and wins a majority before slower peers time out and start competing elections.

---

### Exercise 3: Implementing a Linearizable Read Endpoint (`GET /client/get/<key>`)
1. **Stale Read Problem:** During a network partition (Use Case 3), the isolated old leader (`node1`) does not immediately know a new leader was elected in the majority partition. If `node1` serves reads directly from its local `kv_store`, it will return outdated values (violating linearizability).
2. **How Raft Solves Stale Reads:**
   * **ReadIndex:** When a leader receives a read request, it records its current `commit_index` as `readIndex`, sends a round of empty heartbeats to confirm it is still recognized as leader by a majority, waits until `last_applied >= readIndex`, and then serves the read.
   * **Leader Leases:** Followers promise not to grant votes to any other candidate for a bounded lease duration after receiving a heartbeat (assuming bounded clock drift), allowing the leader to serve local reads safely during the lease window.
3. **Sample Endpoint Implementation:**
```python
@app.route("/client/get/<key>", methods=["GET"])
def client_get(key):
    with raft.lock:
        if raft.is_paused:
            return jsonify({"error": f"{NODE_ID} is paused"}), 503
        if raft.state != LEADER:
            return jsonify({"error": "Not leader", "leader_id": raft.leader_id}), 400
        if key not in raft.kv_store:
            return jsonify({"error": "Key not found"}), 404
        return jsonify({"key": key, "value": raft.kv_store[key], "term": raft.current_term})
```

---

### Exercise 4: Persistent Storage Across Container Restarts
1. **Safety Violation Without Persistence (Double Voting):**
   * Suppose `node3` votes for `node1` in `Term 2` and crashes before persisting `voted_for = "node1"`.
   * `node3` reboots in `Term 2` with `voted_for = None`.
   * Another candidate (`node2`) requests votes for `Term 2`. `node3` grants a second vote in the **same term**, allowing two different leaders (`node1` and `node2`) to reach a majority of 3 in `Term 2` (**Split Brain**), which can cause conflicting committed entries at the same log index.
2. **Atomic Persistence Helper:**
```python
import json

STATE_FILE = "/tmp/raft_state.json"

def _save_state(self):
    state = {
        "current_term": self.current_term,
        "voted_for": self.voted_for,
        "log": self.log,
        "last_included_index": self.last_included_index,
        "last_included_term": self.last_included_term,
        "snapshot_data": self.snapshot_data
    }
    tmp_file = STATE_FILE + ".tmp"
    with open(tmp_file, "w") as f:
        json.dump(state, f)
    os.replace(tmp_file, STATE_FILE)  # Atomic rename prevents partial writes on crash
```
