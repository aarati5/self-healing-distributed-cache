# Self-Healing Distributed Cache (Project 05 — Backend Mastery)

Your own Redis-like cluster in **pure Java** — no external libraries, no
Spring, no Maven dependency downloads needed. Just JDK 11+ and `javac`.

It ticks every box from the brief:

| # | Requirement | Where it's implemented |
|---|---|---|
| 1 | Multiple independent nodes forming one logical cluster | `CacheNode.java` — run the same jar N times with different `--id`/`--port` |
| 2 | Consistent hashing (not modulo) | `HashRing.java` — MD5 ring + 150 virtual nodes per physical node |
| 3 | Replicate every key to ≥1 extra node; reads survive primary loss | `ApiServer.handlePut/handleGet` — writes go to `owners` list, reads fall through the list |
| 4 | Auto-detect failed node (heartbeat/gossip) + reroute | `Membership.java` — all-to-all heartbeat with piggy-backed gossip snapshot |
| 5 | Auto-rebalance on node join/leave, zero downtime | `Rebalancer.java` — background reconciliation loop every 3s |
| 6 | TTL expiry, consistent across replicas | `CacheStore.java` — absolute expiry timestamps, replicated as-is |
| 7 | Survive a live node kill mid-traffic, ~0 failed requests | `DemoClient.java` — traffic generator + 1 configurable retry in `ApiServer` |

---

## 1. Prerequisites

You only need a JDK (11 or newer — this was built and tested on JDK 21).

Check you have one:
```bash
java -version
javac -version
```
If `javac` is missing on Windows/macOS/Linux, install **Temurin JDK 21**
from https://adoptium.net (pick the one for your OS) and re-check.

---

## 2. Folder layout

```
self-healing-cache/
  src/main/java/com/yatin/selfheal/
    NodeInfo.java       - one entry in the membership table
    Membership.java     - heartbeat/gossip failure detector
    HashRing.java       - consistent hashing ring
    CacheEntry.java )
    CacheStore.java )   - local key/value store + TTL sweep
    HttpUtil.java        - tiny HTTP client wrapper
    Rebalancer.java      - background auto-rebalance loop
    ApiServer.java       - all HTTP endpoints (client + internal)
    CacheNode.java        - main() / process entry point
    DemoClient.java       - traffic generator for the live-kill demo
  README.md   <- you are here
```

---

## 3. Compile it

From the `self-healing-cache` folder:

```bash
mkdir out
javac -d out $(find src -name "*.java")          # macOS/Linux
```
On **Windows (cmd/PowerShell)** there's no `find`, so either use the
provided `build.bat`, or run:
```powershell
javac -d out (Get-ChildItem -Recurse -Filter *.java src | % FullName)
```

You should get no output and a populated `out/` folder — that means it compiled clean.

---

## 4. Run a 3-node cluster

Open **3 separate terminals** (this is the whole point — independent processes, req. 1).

**Terminal 1:**
```bash
cd out
java -cp . com.yatin.selfheal.CacheNode --id=n1 --port=8081 --peers=n1@localhost:8081,n2@localhost:8082,n3@localhost:8083 --rf=2
```

**Terminal 2:**
```bash
cd out
java -cp . com.yatin.selfheal.CacheNode --id=n2 --port=8082 --peers=n1@localhost:8081,n2@localhost:8082,n3@localhost:8083 --rf=2
```

**Terminal 3:**
```bash
cd out
java -cp . com.yatin.selfheal.CacheNode --id=n3 --port=8083 --peers=n1@localhost:8081,n2@localhost:8082,n3@localhost:8083 --rf=2
```

`--rf=2` means every key is stored on its primary owner **plus one
replica** (requirement 3). You can push it to 3 for a bigger cluster.

Each node prints a banner with example `curl` commands when it starts.

---

## 5. Try the basic API (any node can be hit for any key)

```bash
# write a key with a 60s TTL, via node 1
curl -X PUT "http://localhost:8081/cache/hello?ttlMs=60000" -d "world"

# read it back — even through a DIFFERENT node
curl "http://localhost:8083/cache/hello"

# see the full cluster + membership view of a node
curl "http://localhost:8081/status"

# delete it
curl -X DELETE "http://localhost:8081/cache/hello"
```

Because every node hashes the key the same way (`HashRing`), it doesn't
matter which node you talk to — it forwards internally to whichever
node(s) actually own that key.

---

## 6. Prove it's self-healing (this is the actual demo for req. 4/5/7)

**Step A — start continuous traffic** against node 1 in a 4th terminal:
```bash
cd out
java -cp . com.yatin.selfheal.DemoClient http://localhost:8081 100
```
It prints running success/failure counters once a second.

**Step B — find and kill one of the OTHER nodes mid-traffic.**
List Java processes and note the PIDs:
```bash
jps -l
```
Kill node 2 (say its PID is 1234):
```bash
kill -9 1234     # macOS/Linux
taskkill /PID 1234 /F   # Windows
```

Watch the DemoClient output. Within a couple of heartbeat cycles
(~3 seconds by default) `failed` should stay at or near **0**, because
reads/writes automatically fall through to the surviving replica
(`ApiServer.handleGet` walks the owner list; `Membership` has already
marked the dead node `DEAD` so it's skipped, req. 4).

**Step C — restart the killed node** with the exact same command from
step 4. Watch its `/status` — within a few seconds (`--rebalanceMs`,
default 3000ms) the `Rebalancer` on the *other* nodes will notice it's
alive again and push back the keys it should own (req. 5), with zero
interruption to the traffic still running in terminal 4.

```bash
curl "http://localhost:8082/status"
```

---

## 7. TTL behaviour (req. 6)

```bash
curl -X PUT "http://localhost:8081/cache/short?ttlMs=3000" -d "gone-soon"
curl "http://localhost:8081/cache/short"     # -> gone-soon
sleep 4
curl "http://localhost:8081/cache/short"     # -> 404 not found
```
The expiry is stored and replicated as an **absolute timestamp**, so all
replicas of a key expire at the same instant rather than drifting.

---

## 8. Config knobs (all optional CLI flags on `CacheNode`)

| Flag | Default | Meaning |
|---|---|---|
| `--rf` | 2 | Replication factor (primary + N-1 replicas) |
| `--heartbeatMs` | 1000 | How often nodes ping each other |
| `--deadThreshold` | 3 | Missed heartbeats before a node is marked DEAD |
| `--rebalanceMs` | 3000 | How often the background rebalancer runs |
| `--retryCount` | 1 | Extra retry on a single owner before falling through to the next one (req. 7) |

---

## 9. Stretch goals (from the brief, not yet built — good next steps for your blackbook)

- **LRU/LFU eviction under memory pressure** — add a max-size bound to
  `CacheStore` and evict the least-recently/least-frequently used entry
  when it's exceeded.
- **Quorum reads/writes** — change `handlePut`/`handleGet` in
  `ApiServer` to require `ceil((rf+1)/2)` acknowledgements instead of
  "at least 1", for stronger consistency at the cost of availability.

## 10. What to say in your viva/defense

- **Consistent hashing, not modulo**: explain that with modulo hashing
  (`hash(key) % N`), adding/removing *any* node reshuffles almost every
  key. Here, `HashRing` only reshuffles the keys that literally fall
  between the new node's ring position and its neighbour — that's the
  textbook justification for using consistent hashing in a cache/DB
  cluster (same idea Cassandra, DynamoDB, and Redis Cluster use).
- **Why gossip/heartbeat instead of a central coordinator**: no single
  point of failure — every node independently decides who's alive.
- **Why absolute expiry timestamps, not relative TTLs**: relative TTLs
  ("expire in 5000ms") would drift depending on when each replica
  received the write; absolute timestamps keep all replicas consistent.
