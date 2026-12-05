# Distributed Blood Bank Network (BCS515D – Distributed Systems)

Hospitals need blood *now*. A single central server is a single point of failure, and concurrent requests can
hand the same last unit to two hospitals. This project replaces it with **independent nodes** (separate OS
processes talking over the network) that stay **consistent and available** when nodes crash.

Pure Python 3 standard library (XML-RPC, threading). **No installs needed.**

## Architecture

```mermaid
flowchart LR
    H1[Hospital client] -- RPC --> B1
    H2[Hospital client] -- RPC --> B2
    subgraph Blood bank replicas
      B1[bank-1] <--> B2[bank-2] <--> B3[bank-3 = leader]
      B1 <--> B3
    end
    NS[(Name Server<br/>+ time server :9000)]
    FS[(File Server<br/>:9001)]
    H1 -. lookup / Cristian .-> NS
    B1 & B2 & B3 -. register / lookup .-> NS
    B1 & B2 & B3 -- 2PC prepare/commit --> FS
```

| Node | Port | Role |
|---|---|---|
| `name_server.py` | 9000 | Name service + reference clock |
| `file_server.py` | 9001 | Distributed file service, 2PC participant |
| `bank_node.py --id N` | 9100+N | Replica: inventory, RA lock, election, 2PC, consensus, WAL |
| `hospital.py` | – | Client with failover, Cristian sync, Lamport clock |
| `admin.py` | – | Cluster status, fault injection |
| `demo.py` | – | Automated run of every scenario with PASS/FAIL checks |

## Syllabus requirement → implementation

| Requirement | Where |
|---|---|
| Architecture, resource sharing | 6+ separate processes sharing replicated blood inventory |
| Request-reply, RPC | XML-RPC everywhere (`common.call`), e.g. `request_blood`, `prepare`, `ping` |
| Name service | `name_server.py`: register / lookup / list; no hard-coded peers |
| File service | `file_server.py`: upload, download, read, write, append, list; stores receipts, `audit.log`, `donors.log` |
| Physical clocks | **Cristian** (hospital ↔ name server) and **Berkeley** (leader averages bank clocks, `_berkeley_round`) |
| Logical clocks | **Lamport** clock on every message; shown as `L=` in every log line |
| Mutual exclusion | **Ricart-Agrawala** per blood type (`_ra_acquire`, `ra_request`) |
| Leader election | **Bully** (`start_election`); heartbeats detect a dead leader |
| Consensus | Leader proposes donation, **majority accepts** (`donate_as_leader`, `accept`, `learn`); writes also need a **quorum** of live banks |
| Distributed transactions | **Two-Phase Commit**: home bank coordinates all bank replicas + file server (`_run_2pc`) |
| Concurrency control | RA lock + stock reservation during prepare |
| Failure handling & recovery | Heartbeats, **write-ahead log** replay, in-doubt resolution (`_resolver_loop`), presumed abort, client failover + idempotent retries |
| Replication | Full replication through 2PC/consensus; anti-entropy catch-up (`_sync`) for restarted nodes |

### Request flow (2PC)
```mermaid
sequenceDiagram
    participant H as Hospital
    participant C as Home bank (coordinator)
    participant P as Other banks + File server
    H->>C: request_blood(O-, 1)
    C->>P: Ricart-Agrawala REQUEST (Lamport ts)
    P-->>C: REPLY (or deferred)
    Note over C: ENTER critical section
    C->>P: PREPARE (reserve stock / stage receipt, WAL forced)
    P-->>C: YES / NO
    Note over C: log DECISION (commit point)
    C->>P: COMMIT or ABORT
    C-->>H: receipt / reason
```

## Run it

**Quick check (everything automated, ~2 minutes):**
```bash
python demo.py
```

**Manual demo, one terminal each (best for the viva):**
```bash
python name_server.py
python file_server.py
python bank_node.py --id 1 --skew 4
python bank_node.py --id 2 --skew -3
python bank_node.py --id 3 --skew 2
python hospital.py --name City request O- 1 --bank 1
python hospital.py --name Metro request O- 1 --bank 2     # run both at the same moment
python admin.py status
```
`--skew` simulates a wrong physical clock so Cristian/Berkeley have something to fix.

Useful commands:
```bash
python hospital.py --name H1 inventory
python hospital.py --name H1 donate A+ 3
python hospital.py --name H1 receipts            # list files on the file server
python admin.py fault bank-2 vote_no             # force a NO vote -> 2PC aborts
python admin.py fault bank-1 crash_on_commit     # crash after YES, before COMMIT
python admin.py fault bank-2 crash_after_decision# coordinator crash (shows 2PC blocking)
python admin.py fault bank-2 none
```
Kill any node with Ctrl+C and restart it with the same command: it recovers from `data/*.wal`.

## Test cases (all automated in `demo.py`)

| # | Scenario | Expected |
|---|---|---|
| 1 | Hospital requests blood through the name service | Granted, receipt on file server, stock identical on all banks |
| 2 | Two hospitals, two different banks, last unit of O- | Exactly one succeeds, stock never negative |
| 3 | One bank votes NO | 2PC aborts, no stock change anywhere |
| 4 | Donation | Majority accepts, replicated everywhere |
| 5 | Kill the leader | Heartbeat detects, Bully elects bank-2, requests still served |
| 6 | Bank crashes between PREPARE and COMMIT | Others commit; on restart it replays WAL and resolves the in-doubt tx |
| 7 | Only 1 of 3 banks alive | Writes refused (no quorum) instead of risking inconsistency |
| 8 | Restart old leader | Catches up missed transactions, wins Bully election again |

## Known limitations (good viva answers)
* 2PC is blocking: if the coordinator dies after the decision, in-doubt participants wait until it (or a peer that knows the outcome) is back.
* Consensus is a simplified single-leader majority vote (Paxos/Raft-lite), not full Raft with terms and log matching.
* All nodes run on `127.0.0.1` by default; change `HOST` in `common.py` and the name-server address to use several machines.
* The file server is a single node (not replicated); only blood-bank inventory is replicated.

## Team
Add your names and USNs here.
