# Distributed Systems Lab: Raft Consensus Algorithm

This repository contains a complete, interactive **Raft Consensus Algorithm Lab** implemented in Python, Flask, and Docker Compose. It runs a 5-node cluster where every container exposes a real-time web dashboard visualizing leader elections, terms, color-coded log entries, log compaction (snapshotting), and interactive chaos/network-partition controls.

---

## 1. How Raft Works (Student Guide)

Consensus allows a cluster of machines to work together as a coherent group that can survive the failures of some of its members. Raft achieves consensus by decomposing the problem into three sub-problems:

### A. Server States & Terms
At any given time, every node is in one of three states:
1. **Follower:** Passive; responds to RPCs from Leaders and Candidates.
2. **Candidate:** Actively campaigning to become the new Leader after an election timeout expires.
3. **Leader:** Handles all client writes and replicates log entries to Followers.

Time in Raft is divided into **Terms** (monotonically increasing integers). Terms act as a logical clock, allowing nodes to detect stale information (e.g., an old leader returning from a network partition).

### B. Leader Election
* Followers expect periodic heartbeats (`AppendEntries` RPCs with empty logs) from the Leader.
* If a Follower receives no communication over a randomized **Election Timeout** (`2.0s – 3.5s` in this lab), it assumes there is no viable leader, increments `current_term`, transitions to **Candidate**, votes for itself, and sends `RequestVote` RPCs to all peers.
* A Candidate wins the election if it receives votes from a **quorum** (majority: $\lfloor N/2 \rfloor + 1 = 3$ out of 5 nodes).
* **Log Completeness Rule:** Voters reject `RequestVote` RPCs if the candidate's log is less up-to-date than their own (compared first by `last_log_term`, then by `last_log_index`).

### C. Log Replication & Safety
1. A client sends a command (`Key = Value`) to the **Leader**.
2. The Leader appends the entry to its local log with its `current_term` and next `index` (**Yellow / Appended**).
3. On the next heartbeat cycle, the Leader sends `AppendEntries` RPCs to all Followers.
4. Once a **majority** of nodes have written the entry to their logs, the Leader advances its `commit_index` and applies the entry to its key-value state machine (**Green / Committed**).
5. The Leader notifies Followers of the updated `commit_index` in subsequent heartbeats so they commit and apply the entry too.

### D. Log Compaction & Snapshotting
* In long-running systems, logs grow indefinitely. Raft solves this via **Snapshotting**: committed entries up to `commit_index` are collapsed into a state machine snapshot (`last_included_index`, `last_included_term`, and the key-value dictionary), and the prefix of the log is discarded (**Purple / Compacted**).
* If a Follower lags so far behind that the Leader has already discarded the entries it needs, the Leader sends an `InstallSnapshot` RPC instead of `AppendEntries`.

---

## 2. Quick Start

### Start the 5-Node Cluster
```bash
docker compose up --build -d
```

### Open the Web Dashboards
Each node exposes its dashboard on a dedicated host port:
* **Node 1:** [http://localhost:5001](http://localhost:5001)
* **Node 2:** [http://localhost:5002](http://localhost:5002)
* **Node 3:** [http://localhost:5003](http://localhost:5003)
* **Node 4:** [http://localhost:5004](http://localhost:5004)
* **Node 5:** [http://localhost:5005](http://localhost:5005)

*(Opening any node's page displays the status of all 5 nodes simultaneously, plus interactive Chaos Controls to pause nodes or trigger network partitions without needing CLI commands.)*

---

## 3. Lab Use Cases & Walkthroughs

### Use Case 1: Initial Leader Election & Log Replication
1. Open [http://localhost:5001](http://localhost:5001). Within ~3 seconds, one node becomes `LEADER` (green top border) in `Term 1`.
2. Open the dashboard URL of that **Leader** (e.g., if `node3` is leader, open `http://localhost:5003`).
3. Enter `x = 100` and click **Append Entry**.
4. Watch the entry appear in **Yellow (`APPENDED`)** and immediately transition to **Green (`COMMITTED`)** across all 5 nodes once a quorum of 3 acknowledges it.

### Use Case 2: Node Crash & Recovery (Pause/Resume or Docker Stop/Start)
1. Identify the current Leader on the dashboard.
2. Click **Pause (Crash) Node** on the Leader's card (or run `docker stop raft_node3` in a terminal).
3. Observe:
   * The stopped node turns **Red (`PAUSED / OFFLINE`)**.
   * After ~2–3 seconds, one of the remaining 4 nodes times out, increments the term (`Term 2`), and wins the election.
4. Submit a new entry (`y = 200`) to the new Leader. Since 4 out of 5 nodes are active (quorum = 3), it commits cleanly.
5. Click **Resume Node** (or `docker start raft_node3`). The former leader steps down to `FOLLOWER`, updates to `Term 2`, and catches up on `y = 200`.

### Use Case 3: Network Partition (Split-Brain Prevention)
1. Click **Partition [node1,node2] vs [node3,4,5]** in the Chaos Controls toolbar (or use `docker network disconnect`).
2. **Observe the Minority Partition (`http://localhost:5001`):**
   * If `node1` was Leader, it remains in `LEADER` state momentarily because it cannot hear the majority partition.
   * Try appending `z = 999` on `node1`. It stays **Yellow (`APPENDED`) forever**! With only 2 nodes reachable, `node1` cannot form a quorum of 3 and **cannot commit**.
3. **Observe the Majority Partition (`http://localhost:5003`):**
   * `node3`, `node4`, and `node5` (3 nodes = quorum) elect a new Leader in a higher term and commit new entries (e.g., `z = 555`).
4. Click **Heal Network Partition**.
5. `node1` receives a heartbeat with a higher term, reverts to `FOLLOWER`, **discards its uncommitted `z = 999` entry**, and overwrites its log with the majority's committed `z = 555` entry.

### Use Case 4: Log Compaction & `InstallSnapshot`
1. Pause `node5` using **Pause (Crash) Node**.
2. On the Leader's dashboard, append 4–5 entries (`a=1`, `b=2`, `c=3`, `d=4`) and click **Compact Log (Snapshot)**.
3. Notice the Leader's log entries collapse into a **Purple `[SNAPSHOT 1..X]`** block.
4. Resume `node5`. Because `node5` is missing entries that were already compacted into the snapshot, the Leader automatically sends an `InstallSnapshot` RPC to bring `node5` up to date.

---

## 4. Student Exercises

### Exercise 1: Quorum Failure Threshold
**Task:** Pause/stop nodes one by one until the cluster can no longer elect a leader or commit writes.
1. How many nodes must fail before the 5-node cluster becomes unavailable for writes?
2. Why does a 5-node cluster tolerate the exact same number of crash failures as a 4-node cluster, yet production Raft deployments always use odd numbers (3, 5, 7)?

### Exercise 2: Split Vote Analysis
**Task:** Modify `ELECTION_TIMEOUT_MIN` and `ELECTION_TIMEOUT_MAX` in `raft_node.py` so that all nodes have an identical deterministic timeout (e.g., both set to `2.0`), rebuild with `docker compose up --build -d`, and pause the current leader.
1. Observe the term numbers and container logs (`docker compose logs -f`). What happens during elections?
2. Restore the randomized timeout and explain why randomization is essential to liveness in Raft.

### Exercise 3: Implementing a Linearizable Read Endpoint (`GET /client/get/<key>`)
**Task:** Add a `GET /client/get/<key>` route in `raft_node.py` that returns the value of `<key>` from `raft.kv_store`.
1. What happens if a client reads from a partitioned old Leader (like `node1` in Use Case 3) without verifying quorum?
2. Research and explain how Raft prevents **stale reads** (e.g., *ReadIndex* heartbeat confirmation or *Leader Leases*).

### Exercise 4: Persistent Storage Across Container Restarts
**Task:** Currently, `current_term`, `voted_for`, and `log` are stored in Python memory. If a container is restarted via `docker restart`, it loses its state and relies on the leader to replay the entire log.
1. Modify `RaftNode` to persist `current_term`, `voted_for`, `log`, `last_included_index`, and `last_included_term` to disk (`/tmp/raft_state.json`) whenever they change, and reload them in `__init__`.
2. Explain what specific safety violation could occur in a real deployment if a node forgot `voted_for` after a crash and rebooted within the same term.

---

*Instructors: See `INSTRUCTOR_SOLUTIONS.md` for the grading rubric and complete solution key.*
