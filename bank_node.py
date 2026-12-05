#!/usr/bin/env python3
"""BLOOD BANK NODE - one replica of the distributed blood-bank network.

Implements (one replica per process):
  * RPC server + name-service registration          (request-reply / RPC, naming)
  * Lamport logical clocks on every message          (logical clocks)
  * Berkeley clock synchronisation (leader = master) (physical clocks)
  * Ricart-Agrawala distributed mutual exclusion     (lock per blood type)
  * Heartbeats + Bully leader election               (failure detection, election)
  * Simplified Paxos/Raft majority consensus         (donations, via the leader)
  * Two-Phase Commit coordinator AND participant     (blood transfers)
  * Write-ahead log, crash recovery, in-doubt resolution, anti-entropy replication
"""
import argparse
import os
import random
import threading
import time
import uuid

from common import *
import json


# =====================================================================
# Write-ahead log
# =====================================================================
class WAL:
    def __init__(self, path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.path, self.lock = path, threading.Lock()

    def append(self, entry):
        with self.lock, open(self.path, "a") as f:
            f.write(json.dumps(entry) + "\n")
            f.flush()
            os.fsync(f.fileno())                       # force to disk before continuing

    def read(self):
        out = []
        if os.path.exists(self.path):
            for line in open(self.path):
                try:
                    out.append(json.loads(line))
                except ValueError:
                    pass                               # torn write at crash time
        return out


class Bank:
    def __init__(self, node_id, port, skew):
        self.id, self.port, self.name = node_id, port, f"bank-{node_id}"
        self.url = url(port)
        self.offset = skew                             # simulated clock error (seconds)
        self.lamport = LamportClock()
        self._log = Logger(self.name, self.lamport, self.now, os.path.join(LOG_DIR, f"{self.name}.log"))

        self.lock = threading.RLock()                  # protects the replicated state below
        self.inventory = dict(DEFAULT_STOCK)
        self.reserved = {t: 0 for t in DEFAULT_STOCK}
        self.pending, self.pending_since = {}, {}      # tx -> op (prepared, outcome unknown)
        self.committed, self.aborted, self.decisions = {}, set(), {}
        self.active = set()                            # txs this process is coordinating right now

        self.peers, self.alive = {}, {}
        self.leader = None
        self.electing, self.elect_guard, self.coord_event = False, threading.Lock(), threading.Event()
        self.fault = None

        self.ra_cond, self.ra = threading.Condition(), {}          # Ricart-Agrawala state
        self.local_locks, self.local_guard = {}, threading.Lock()

        self.wal = WAL(os.path.join(DATA_DIR, f"{self.name}.wal"))
        self._recover()

    # ------------------------------------------------------------------
    # clock
    # ------------------------------------------------------------------
    def now(self):
        return time.time() + self.offset

    def get_clock(self, lc):
        self.lamport.update(lc)
        return self.now()

    def adjust_clock(self, lc, delta):
        self.lamport.update(lc)
        self.offset += delta
        self._log(f"BERKELEY: clock adjusted by {delta:+.3f}s")
        return True

    # ------------------------------------------------------------------
    # recovery from the write-ahead log
    # ------------------------------------------------------------------
    def _apply(self, op):
        if op["kind"] == "withdraw":
            self.inventory[op["type"]] -= op["units"]
        elif op["kind"] == "donate":
            self.inventory[op["type"]] += op["units"]

    def _recover(self):
        entries = self.wal.read()
        for e in entries:
            t, tx = e["type"], e.get("tx")
            if t == "PREPARE":
                self.pending[tx], self.pending_since[tx] = e["op"], 0
            elif t == "COMMIT":
                self.pending.pop(tx, None)
                if tx not in self.committed:
                    self._apply(e["op"])
                    self.committed[tx] = e["op"]
                self.decisions[tx] = "commit"
            elif t == "ABORT":
                self.pending.pop(tx, None)
                self.aborted.add(tx)
                self.decisions[tx] = "abort"
            elif t == "DECISION":
                self.decisions[tx] = e["d"]
        for op in self.pending.values():
            if op["kind"] == "withdraw":
                self.reserved[op["type"]] += op["units"]
        if entries:
            self._log(f"RECOVERY: replayed {len(entries)} WAL records -> {len(self.committed)} committed txs, "
                      f"{len(self.pending)} in-doubt")

    # ------------------------------------------------------------------
    # peers, heartbeats, anti-entropy
    # ------------------------------------------------------------------
    def _lookup(self, name):
        return call(NS_URL, "lookup", name)

    def _refresh_peers(self):
        try:
            names = call(NS_URL, "list_names", "bank-", timeout=2)
        except Exception:
            return
        for n, u in names.items():
            pid = int(n.split("-")[1])
            if pid != self.id:
                self.peers[pid] = u

    def _ping_all(self, misses):
        for pid, u in list(self.peers.items()):
            try:
                call(u, "ping", self.lamport.tick(), timeout=1.5)
                misses[pid] = 0
                if self.alive.get(pid) is False:
                    self._log(f"HEARTBEAT: bank-{pid} is UP again")
                self.alive[pid] = True
            except Exception:
                misses[pid] = misses.get(pid, 0) + 1
                if misses[pid] >= 2 and self.alive.get(pid, True):
                    self.alive[pid] = False
                    self._log(f"HEARTBEAT: bank-{pid} is DOWN (missed {misses[pid]} heartbeats)")

    def ping(self, lc):
        self.lamport.update(lc)
        return {"id": self.id, "leader": self.leader or 0}

    def _alive_peers(self):
        return {pid: u for pid, u in self.peers.items() if self.alive.get(pid, False)}

    def _has_quorum(self):
        n = 1 + len(self._alive_peers())
        return n >= QUORUM, n

    def _heartbeat_loop(self):
        misses, tick = {}, 0
        while True:
            time.sleep(HEARTBEAT_INTERVAL)
            tick += 1
            self._refresh_peers()
            self._ping_all(misses)
            if self.leader is None:
                threading.Thread(target=self.start_election, daemon=True).start()
            elif self.leader != self.id and not self.alive.get(self.leader, True):
                self._log(f"leader bank-{self.leader} FAILED -> starting election")
                self.leader = None
                threading.Thread(target=self.start_election, daemon=True).start()
            if tick % 5 == 0:
                self._sync()

    def get_committed(self, lc):
        self.lamport.update(lc)
        with self.lock:
            return [[tx, op] for tx, op in self.committed.items()]

    def _sync(self):
        """Replication catch-up (anti-entropy): pull committed ops we have missed."""
        got = 0
        for pid, u in self._alive_peers().items():
            try:
                ops = call(u, "get_committed", self.lamport.tick(), timeout=3)
            except Exception:
                continue
            for tx, op in ops:
                if tx not in self.committed:
                    self._apply_commit(tx, op)
                    got += 1
        if got:
            self._log(f"REPLICATION: caught up {got} missed committed op(s) from peers")

    # ------------------------------------------------------------------
    # BULLY leader election
    # ------------------------------------------------------------------
    def election(self, lc, from_id):
        self.lamport.update(lc)
        if from_id < self.id:
            self._log(f"BULLY: ELECTION msg from bank-{from_id} -> reply OK, I take over")
            threading.Thread(target=self.start_election, daemon=True).start()
            return "OK"
        return "IGNORE"

    def coordinator(self, lc, leader_id):
        self.lamport.update(lc)
        if leader_id < self.id:                       # a weaker node claimed leadership: bully it
            threading.Thread(target=self.start_election, daemon=True).start()
            return False
        self.leader = leader_id
        self.coord_event.set()
        self._log(f"BULLY: COORDINATOR announcement -> leader is bank-{leader_id}")
        return True

    def start_election(self):
        with self.elect_guard:
            if self.electing:
                return
            self.electing = True
        try:
            while True:
                self.coord_event.clear()
                self._log("BULLY: starting election")
                got_ok = False
                for pid in sorted(p for p in self.peers if p > self.id):
                    try:
                        if call(self.peers[pid], "election", self.lamport.tick(), self.id, timeout=2) == "OK":
                            got_ok = True
                    except Exception:
                        pass                           # dead higher node: no answer
                if not got_ok:
                    self._become_leader()
                    return
                if self.coord_event.wait(ELECTION_WAIT):
                    return
                self._log("BULLY: no COORDINATOR message arrived, restarting election")
        finally:
            with self.elect_guard:
                self.electing = False

    def _become_leader(self):
        self.leader = self.id
        self._log("BULLY: *** I AM THE LEADER (coordinator) ***")
        for pid, u in self.peers.items():
            try:
                call(u, "coordinator", self.lamport.tick(), self.id, timeout=2)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # BERKELEY physical clock synchronisation (run by the leader)
    # ------------------------------------------------------------------
    def _leader_loop(self):
        time.sleep(6)
        while True:
            if self.leader == self.id:
                try:
                    self._berkeley_round()
                except Exception as e:
                    self._log(f"berkeley error: {e}")
            time.sleep(BERKELEY_INTERVAL)

    def _berkeley_round(self):
        diffs = {self.id: 0.0}
        for pid, u in self._alive_peers().items():
            try:
                t0 = self.now()
                remote = call(u, "get_clock", self.lamport.tick(), timeout=2)
                t1 = self.now()
                diffs[pid] = (remote + (t1 - t0) / 2) - t1      # RTT-compensated offset vs. master
            except Exception:
                pass
        avg = sum(diffs.values()) / len(diffs)
        self._log("BERKELEY: offsets vs leader: " +
                  ", ".join(f"bank-{p}={d:+.3f}s" for p, d in sorted(diffs.items())) + f"  -> avg {avg:+.3f}s")
        for pid, d in diffs.items():
            if pid == self.id:
                self.adjust_clock(0, avg - d)
            else:
                try:
                    call(self.peers[pid], "adjust_clock", self.lamport.tick(), avg - d, timeout=2)
                except Exception:
                    pass

    # ------------------------------------------------------------------
    # RICART-AGRAWALA distributed mutual exclusion (one lock per blood type)
    # ------------------------------------------------------------------
    def _local_lock(self, res):
        with self.local_guard:
            return self.local_locks.setdefault(res, threading.Lock())

    def _ra_acquire(self, res):
        self._local_lock(res).acquire()               # serialise threads of this node first
        with self.ra_cond:
            st = self.ra.setdefault(res, {"state": "RELEASED", "ts": 0})
            st["state"], st["ts"] = "WANTED", self.lamport.tick()
            ts = st["ts"]
        self._log(f"RA: REQUEST critical section '{res}' (ts={ts}) -> asking all peers")

        def ask(pid, u):
            try:
                call(u, "ra_request", self.lamport.tick(), res, ts, self.id, timeout=60)
            except Exception:
                pass                                   # a crashed peer cannot object: treated as granted

        threads = [threading.Thread(target=ask, args=(pid, u)) for pid, u in list(self.peers.items())]
        [t.start() for t in threads]
        [t.join() for t in threads]
        with self.ra_cond:
            self.ra[res]["state"] = "HELD"
        self._log(f"RA: all replies received -> ENTER critical section '{res}'")

    def _ra_release(self, res):
        with self.ra_cond:
            self.ra[res]["state"] = "RELEASED"
            self.ra_cond.notify_all()
        self._log(f"RA: EXIT critical section '{res}' (deferred replies sent)")
        self._local_lock(res).release()

    def ra_request(self, lc, res, ts, pid):
        """Reply immediately unless we hold the CS, or want it with an earlier (timestamp, id)."""
        self.lamport.update(lc)
        deferred = False
        with self.ra_cond:
            st = self.ra.setdefault(res, {"state": "RELEASED", "ts": 0})
            while st["state"] == "HELD" or (st["state"] == "WANTED" and (st["ts"], self.id) < (ts, pid)):
                if not deferred:
                    deferred = True
                    self._log(f"RA: DEFER reply to bank-{pid} for '{res}' "
                              f"(mine: {st['state']} ts={st['ts']}, theirs ts={ts})")
                self.ra_cond.wait(timeout=1)
        if deferred:
            self._log(f"RA: sending deferred REPLY to bank-{pid} for '{res}'")
        return self.lamport.tick()

    # ------------------------------------------------------------------
    # TWO-PHASE COMMIT - participant side
    # ------------------------------------------------------------------
    def prepare(self, lc, tx, op, coord):
        self.lamport.update(lc)
        if self.fault == "vote_no":
            self._log(f"2PC PREPARE {tx}: voting NO (injected fault)")
            return "NO:injected fault at " + self.name
        with self.lock:
            if tx in self.pending:
                return "YES"
            if op["kind"] == "withdraw":
                avail = self.inventory[op["type"]] - self.reserved[op["type"]]
                if avail < op["units"]:
                    self._log(f"2PC PREPARE {tx}: voting NO (only {avail} x {op['type']} available)")
                    return f"NO:insufficient stock at {self.name} ({avail} x {op['type']} available)"
                self.reserved[op["type"]] += op["units"]
            self.wal.append({"type": "PREPARE", "tx": tx, "op": op, "coord": coord})
            self.pending[tx], self.pending_since[tx] = op, time.time()
        self._log(f"2PC PREPARE {tx}: voting YES ({op['units']} x {op['type']} reserved, WAL forced)")
        return "YES"

    def commit(self, lc, tx):
        self.lamport.update(lc)
        if self.fault == "crash_on_commit":
            self._log("FAULT INJECTED: crashing after voting YES, before applying COMMIT")
            os._exit(1)
        ok = self._apply_commit(tx)
        if ok:
            self._log(f"2PC COMMIT {tx}: applied; inventory now {self._fmt_inv()}")
        return ok

    def abort(self, lc, tx):
        self.lamport.update(lc)
        with self.lock:
            op = self.pending.pop(tx, None)
            self.pending_since.pop(tx, None)
            if op and op["kind"] == "withdraw":
                self.reserved[op["type"]] -= op["units"]
            if tx not in self.aborted and tx not in self.committed:
                self.wal.append({"type": "ABORT", "tx": tx})
                self.aborted.add(tx)
                self.decisions[tx] = "abort"
        self._log(f"2PC ABORT {tx}: reservation released")
        return True

    def _apply_commit(self, tx, op=None):
        with self.lock:
            if tx in self.committed:
                return True                            # idempotent
            if op is None:
                op = self.pending.get(tx)
            if op is None:
                return False
            if tx in self.pending:
                self.pending.pop(tx)
                self.pending_since.pop(tx, None)
                if op["kind"] == "withdraw":
                    self.reserved[op["type"]] -= op["units"]
            self.wal.append({"type": "COMMIT", "tx": tx, "op": op})
            self._apply(op)
            self.committed[tx] = op
            self.decisions[tx] = "commit"
            return True

    def tx_status(self, lc, tx):
        """Asked by recovering participants / the file server to learn a transaction's outcome."""
        self.lamport.update(lc)
        with self.lock:
            if tx in self.committed:
                return "commit"
            if tx in self.aborted:
                return "abort"
            if tx in self.decisions:
                return self.decisions[tx]
            if tx in self.active:
                return "pending"
            if int(tx.split("-")[0]) == self.id:       # I coordinated it but logged no decision
                self.wal.append({"type": "DECISION", "tx": tx, "d": "abort"})
                self.decisions[tx] = "abort"
                return "abort"                         # presumed abort
        return "unknown"

    def _resolver_loop(self):
        """Recovery of in-doubt transactions (the classic 2PC blocking window)."""
        warned = set()
        while True:
            time.sleep(2)
            for tx in list(self.pending):
                if time.time() - self.pending_since.get(tx, 0) < RESOLVE_AGE:
                    continue
                coord, status = int(tx.split("-")[0]), None
                if coord == self.id:
                    status = self.tx_status(self.lamport.tick(), tx)
                else:
                    cands = [coord] + [p for p in self.peers if p != coord]
                    for pid in cands:
                        if pid not in self.peers:
                            continue
                        try:
                            s = call(self.peers[pid], "tx_status", self.lamport.tick(), tx, timeout=2)
                        except Exception:
                            continue
                        if s in ("commit", "abort"):
                            status = s
                            break
                        if pid == coord and s == "pending":
                            break
                if status == "commit":
                    self._log(f"RECOVERY: in-doubt {tx} resolved -> COMMIT")
                    self._apply_commit(tx)
                elif status == "abort":
                    self._log(f"RECOVERY: in-doubt {tx} resolved -> ABORT")
                    self.abort(0, tx)
                elif tx not in warned:
                    warned.add(tx)
                    self._log(f"RECOVERY: {tx} is IN-DOUBT and coordinator unreachable -> blocked (2PC limitation)")

    # ------------------------------------------------------------------
    # TWO-PHASE COMMIT - coordinator side (this node = the hospital's "home" bank)
    # ------------------------------------------------------------------
    def _parallel(self, targets):
        results = {}

        def run(label, fn):
            try:
                results[label] = fn()
            except Exception as e:
                results[label] = f"NO:unreachable ({type(e).__name__})"

        threads = [threading.Thread(target=run, args=t) for t in targets]
        [t.start() for t in threads]
        [t.join() for t in threads]
        return results

    def request_blood(self, lc, hospital, btype, units, req_id):
        """RPC called by a hospital: reserve `units` of `btype` for it, atomically on every replica."""
        self.lamport.update(lc)
        if btype not in DEFAULT_STOCK or int(units) <= 0:
            return {"ok": False, "reason": "invalid blood type or units", "lc": self.lamport.tick()}
        with self.lock:                                # idempotency: a client may retry after a crash
            for tx, op in self.committed.items():
                if op.get("req") == req_id:
                    return {"ok": True, "tx": tx, "note": "duplicate request: already committed",
                            "coordinator": self.name, "lc": self.lamport.tick()}
            if any(op.get("req") == req_id for op in self.pending.values()):
                return {"ok": False, "retry": True, "reason": "request still in progress", "lc": self.lamport.tick()}
        okq, n = self._has_quorum()
        if not okq:
            self._log(f"REQUEST from {hospital} rejected: no quorum ({n}/{CLUSTER_SIZE} banks alive)")
            return {"ok": False, "reason": f"no quorum ({n}/{CLUSTER_SIZE} banks alive) - refusing to avoid inconsistency",
                    "lc": self.lamport.tick()}
        self._log(f"REQUEST from {hospital}: {units} x {btype}")
        res = f"blood:{btype}"
        self._ra_acquire(res)
        try:
            return self._run_2pc(hospital, btype, int(units), req_id)
        finally:
            self._ra_release(res)

    def _run_2pc(self, hospital, btype, units, req_id):
        tx = f"{self.id}-{uuid.uuid4().hex[:8]}"
        op = {"kind": "withdraw", "type": btype, "units": units, "hospital": hospital, "req": req_id}
        self.active.add(tx)
        try:
            lc = self.lamport.tick()
            stamp = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.now()))
            fname = f"receipt_{tx}.txt"
            receipt = (f"BLOOD TRANSFER RECEIPT\nTransaction : {tx}\nHospital    : {hospital}\n"
                       f"Blood       : {units} x {btype}\nCoordinator : {self.name}\n"
                       f"Time (sync) : {stamp}\nLamport ts  : {lc}\n")
            fs_url = ""
            try:
                fs_url = self._lookup("fileserver")
            except Exception:
                pass
            peers = self._alive_peers()

            # ---- phase 1: PREPARE / vote ----
            self._log(f"2PC [{tx}] PHASE 1: sending PREPARE to {[f'bank-{p}' for p in peers] + ['fileserver']}")
            t1 = [(self.name, lambda: self.prepare(lc, tx, op, self.id))]
            t1 += [(f"bank-{p}", lambda u=u: call(u, "prepare", lc, tx, op, self.id)) for p, u in peers.items()]
            t1 += [("fileserver", (lambda: call(fs_url, "tpc_prepare", lc, tx, fname, receipt, self.id))
                    if fs_url else (lambda: "NO:fileserver not registered"))]
            votes = self._parallel(t1)
            decision = "commit" if all(v == "YES" for v in votes.values()) else "abort"
            self._log(f"2PC [{tx}] votes {votes} -> DECISION: {decision.upper()}")

            self.wal.append({"type": "DECISION", "tx": tx, "d": decision})     # the commit point
            self.decisions[tx] = decision
            if self.fault == "crash_after_decision":
                self._log("FAULT INJECTED: coordinator crashing after logging the decision")
                os._exit(1)

            # ---- phase 2: COMMIT / ABORT ----
            lc2 = self.lamport.tick()
            m = decision
            t2 = [(self.name, lambda: getattr(self, m)(lc2, tx))]
            t2 += [(f"bank-{p}", lambda u=u: call(u, m, lc2, tx)) for p, u in peers.items()]
            if fs_url:
                t2 += [("fileserver", lambda: call(fs_url, "tpc_" + m, lc2, tx))]
            acks = self._parallel(t2)
            for who, r in acks.items():
                if isinstance(r, str) and r.startswith("NO:unreachable"):
                    self._log(f"2PC [{tx}] {who} did not acknowledge {m.upper()} - it will resolve via recovery")

            if decision == "commit":
                self._fs_append("audit.log", f"{stamp} {tx} {hospital} {units}x{btype} COMMITTED by {self.name}")
                return {"ok": True, "tx": tx, "coordinator": self.name, "receipt": fname, "votes": votes,
                        "lc": self.lamport.tick(), "time": stamp}
            reasons = "; ".join(v[3:] for v in votes.values() if v != "YES")
            return {"ok": False, "tx": tx, "reason": f"transaction aborted: {reasons}", "votes": votes,
                    "retry": any("unreachable" in v for v in votes.values()), "lc": self.lamport.tick()}
        finally:
            self.active.discard(tx)

    def _fs_append(self, name, line):
        try:
            call(self._lookup("fileserver"), "append", name, line, timeout=3)
        except Exception:
            pass

    # ------------------------------------------------------------------
    # CONSENSUS (majority vote) - donations are decided by the leader + a majority of banks
    # ------------------------------------------------------------------
    def donate(self, lc, donor, btype, units):
        self.lamport.update(lc)
        if btype not in DEFAULT_STOCK or int(units) <= 0:
            return {"ok": False, "reason": "invalid blood type or units"}
        if self.leader is None:
            return {"ok": False, "retry": True, "reason": "no leader elected yet"}
        if self.leader == self.id:
            return self.donate_as_leader(self.lamport.tick(), donor, btype, int(units))
        try:
            self._log(f"forwarding donation from {donor} to leader bank-{self.leader}")
            return call(self.peers[self.leader], "donate_as_leader", self.lamport.tick(), donor, btype, int(units), timeout=15)
        except Exception as e:
            return {"ok": False, "retry": True, "reason": f"leader unreachable ({type(e).__name__})"}

    def donate_as_leader(self, lc, donor, btype, units):
        self.lamport.update(lc)
        if self.leader != self.id:
            return {"ok": False, "retry": True, "reason": "not the leader"}
        tx = f"{self.id}-{uuid.uuid4().hex[:8]}"
        op = {"kind": "donate", "type": btype, "units": units, "donor": donor}
        peers = self._alive_peers()
        self._log(f"CONSENSUS [{tx}] leader PROPOSES donation {units} x {btype} from {donor}")
        res = self._parallel([(f"bank-{p}", lambda u=u: call(u, "accept", self.lamport.tick(), tx, op))
                              for p, u in peers.items()])
        accepted = 1 + sum(1 for v in res.values() if v is True)
        self._log(f"CONSENSUS [{tx}] votes: {accepted}/{CLUSTER_SIZE} accepted (majority = {QUORUM})")
        if accepted < QUORUM:
            return {"ok": False, "reason": f"no majority ({accepted}/{CLUSTER_SIZE})", "lc": self.lamport.tick()}
        self.wal.append({"type": "DECISION", "tx": tx, "d": "commit"})
        self._apply_commit(tx, op)
        self._parallel([(f"bank-{p}", lambda u=u: call(u, "learn", self.lamport.tick(), tx, op))
                        for p, u in peers.items()])
        self._fs_append("donors.log", f"{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(self.now()))} {donor} donated {units}x{btype}")
        self._log(f"CONSENSUS [{tx}] DECIDED and replicated; inventory now {self._fmt_inv()}")
        return {"ok": True, "tx": tx, "accepted": accepted, "lc": self.lamport.tick()}

    def accept(self, lc, tx, op):
        self.lamport.update(lc)
        if self.fault == "vote_no":
            self._log(f"CONSENSUS [{tx}] rejecting proposal (injected fault)")
            return False
        self.wal.append({"type": "ACCEPT", "tx": tx, "op": op})
        self._log(f"CONSENSUS [{tx}] ACCEPT proposal {op['units']} x {op['type']}")
        return True

    def learn(self, lc, tx, op):
        self.lamport.update(lc)
        self._apply_commit(tx, op)
        self._log(f"CONSENSUS [{tx}] LEARNED decision; inventory now {self._fmt_inv()}")
        return True

    # ------------------------------------------------------------------
    # queries / admin
    # ------------------------------------------------------------------
    def _fmt_inv(self):
        return " ".join(f"{t}={n}" for t, n in self.inventory.items())

    def get_inventory(self, lc):
        self.lamport.update(lc)
        with self.lock:
            return dict(self.inventory)

    def set_fault(self, mode):
        self.fault = None if mode in ("", "none") else mode
        self._log(f"fault mode = {self.fault}")
        return True

    def status(self):
        with self.lock:
            return {"id": self.id, "leader": self.leader or 0,
                    "alive": {str(p): bool(self.alive.get(p, False)) for p in self.peers},
                    "inventory": dict(self.inventory), "reserved": dict(self.reserved),
                    "pending": len(self.pending), "committed": len(self.committed),
                    "lamport": self.lamport.value, "clock_offset": round(self.offset, 3),
                    "fault": self.fault or ""}

    # ------------------------------------------------------------------
    # start-up
    # ------------------------------------------------------------------
    def run(self):
        server = ThreadedXMLRPCServer(self.port)
        server.register_instance(self)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        for _ in range(30):
            try:
                call(NS_URL, "register", self.name, self.url)
                break
            except Exception:
                time.sleep(1)
        self._log(f"up on {self.url} (simulated clock error {self.offset:+.2f}s), registered with name service")
        self._refresh_peers()
        self._ping_all({})
        self._ping_all({})
        self._sync()
        for fn in (self._heartbeat_loop, self._leader_loop, self._resolver_loop, self.start_election):
            threading.Thread(target=fn, daemon=True).start()
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            self._log("shutting down")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int, required=True, choices=BANK_IDS)
    ap.add_argument("--port", type=int)
    ap.add_argument("--skew", type=float, default=None, help="simulated clock error in seconds")
    a = ap.parse_args()
    skew = a.skew if a.skew is not None else random.uniform(-5, 5)
    Bank(a.id, a.port or BANK_BASE_PORT + a.id, skew).run()
