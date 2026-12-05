#!/usr/bin/env python3
"""Automated end-to-end demo / test run. Starts every node as a separate OS process and walks
through all the scenarios (see README). Usage:  python demo.py"""
import shutil
import subprocess
import sys
import threading
import time

from admin import print_status
from common import *
from hospital import Hospital

PY, procs, results = sys.executable, {}, []


def start(name, *args):
    procs[name] = subprocess.Popen([PY, "-u", *args])


def kill(name):
    procs[name].kill()
    procs[name].wait()


def step(t):
    print(f"\n{'=' * 100}\n  {t}\n{'=' * 100}", flush=True)


def check(label, cond):
    results.append((label, bool(cond)))
    print(f"   >>> TEST {'PASS' if cond else 'FAIL'}: {label}", flush=True)


def wait(cond, timeout=45):
    """Poll until cond() is true (slow machines need longer than fixed sleeps)."""
    end = time.time() + timeout
    while time.time() < end:
        try:
            if cond():
                return True
        except Exception:
            pass
        time.sleep(1)
    return False


def st(i):
    return call(call(NS_URL, "lookup", f"bank-{i}"), "status", timeout=3)


def stock(bank_id):
    return call(call(NS_URL, "lookup", f"bank-{bank_id}"), "status")["inventory"]


def main():
    for d in (DATA_DIR, LOG_DIR):
        shutil.rmtree(d, ignore_errors=True)
    try:
        step("0. START NODES: name server, file server, 3 blood banks (separate processes)")
        start("ns", "name_server.py"); time.sleep(1)
        start("fs", "file_server.py"); time.sleep(1)
        for i, skew in ((1, 4.0), (2, -3.0), (3, 2.0)):
            start(f"bank-{i}", "bank_node.py", "--id", str(i), "--skew", str(skew)); time.sleep(1.5)
        wait(lambda: all(st(i)["leader"] == 3 for i in (1, 2, 3)))   # Bully election settled
        time.sleep(7)       # let Berkeley run once
        print_status()
        check("highest-id bank (bank-3) is leader", call(call(NS_URL, "lookup", "bank-1"), "status")["leader"] == 3)

        step("1. NAME SERVICE + CRISTIAN CLOCK SYNC + REQUEST-REPLY RPC (+ 2PC with file server)")
        h1, h2 = Hospital("City-Hospital", 7.0), Hospital("Metro-Hospital", -5.0)
        h1.cristian_sync(); h2.cristian_sync()
        r = h1.request("A+", 2, bank=1)
        check("hospital gets 2xA+ via bank-1", r["ok"])
        fs = call(NS_URL, "lookup", "fileserver")
        check("receipt stored on file server", r["receipt"] in call(fs, "list_files"))
        print(call(fs, "download", r["receipt"]))
        time.sleep(1)
        check("A+ stock replicated on all 3 banks (8 -> 6)", all(stock(i)["A+"] == 6 for i in (1, 2, 3)))

        step("2. MUTUAL EXCLUSION (Ricart-Agrawala): two hospitals race for the LAST unit of O- on different banks")
        out = {}
        ts = [threading.Thread(target=lambda h=h, b=b: out.__setitem__(h.name, h.request("O-", 1, bank=b)))
              for h, b in ((h1, 1), (h2, 2))]
        [t.start() for t in ts]; [t.join() for t in ts]
        wins = sum(1 for v in out.values() if v["ok"])
        check("exactly ONE hospital got the last O- unit", wins == 1)
        check("O- stock is 0 (never negative) on all banks", all(stock(i)["O-"] == 0 for i in (1, 2, 3)))

        step("3. 2PC ABORT: bank-2 is forced to vote NO -> nothing changes anywhere")
        call(call(NS_URL, "lookup", "bank-2"), "set_fault", "vote_no")
        before = stock(1)["B+"]
        r = h1.request("B+", 1, bank=1)
        check("transaction aborted", not r["ok"])
        time.sleep(1)
        check("B+ stock unchanged on all banks", all(stock(i)["B+"] == before for i in (1, 2, 3)))
        call(call(NS_URL, "lookup", "bank-2"), "set_fault", "none")

        step("4. CONSENSUS: donation of 5 x O- is proposed by the leader and needs a majority")
        r = h2.donate("O-", 5)
        check("donation accepted by majority", r["ok"])
        time.sleep(1)
        check("O- = 5 on all banks", all(stock(i)["O-"] == 5 for i in (1, 2, 3)))

        step("5. FAILURE + LEADER ELECTION: kill the leader (bank-3)")
        kill("bank-3")
        wait(lambda: st(1)["leader"] == 2 and st(2)["leader"] == 2)
        time.sleep(2)
        print_status()
        check("bank-2 elected as new leader", call(call(NS_URL, "lookup", "bank-1"), "status")["leader"] == 2)
        r = h1.request("O+", 1)
        check("system keeps serving requests with bank-3 down", r["ok"])

        step("6. CRASH DURING 2PC + RECOVERY: bank-1 crashes after voting YES, before COMMIT")
        call(call(NS_URL, "lookup", "bank-1"), "set_fault", "crash_on_commit")
        r = h2.request("AB+", 1, bank=2)
        check("coordinator still commits (decision was logged)", r["ok"])
        wait(lambda: st(2)["alive"].get("1") is False)      # heartbeat noticed bank-1 is down
        step("6b. NO QUORUM: only bank-2 is alive (1 of 3) -> writes are refused to stay consistent")
        r = h2.request("AB+", 1, bank=2)
        check("request refused without quorum", (not r["ok"]) and "quorum" in r["reason"])
        step("6c. RESTART bank-1: replays its WAL, resolves the in-doubt tx with the coordinator")
        start("bank-1", "bank_node.py", "--id", "1", "--skew", "4.0")
        wait(lambda: stock(1)["AB+"] == 3 and st(1)["pending"] == 0 and st(2)["alive"].get("1") is True)
        print_status()
        check("bank-1 recovered AB+ commit (4 -> 3)", stock(1)["AB+"] == 3)
        check("quorum restored: request works again", h1.request("A-", 1)["ok"])

        step("7. REPLICATION CATCH-UP: restart old leader bank-3 (it missed several transactions)")
        start("bank-3", "bank_node.py", "--id", "3", "--skew", "2.0")
        wait(lambda: st(3)["leader"] == 3 and stock(3) == stock(1) == stock(2) and st(1)["leader"] == 3)
        print_status()
        inv = [stock(i) for i in (1, 2, 3)]
        check("all 3 replicas hold identical inventory", inv[0] == inv[1] == inv[2])
        check("bank-3 (highest id) is leader again via Bully", call(call(NS_URL, "lookup", "bank-1"), "status")["leader"] == 3)

        step("FILES on the distributed file service")
        print(call(fs, "list_files"))
        print(call(fs, "download", "audit.log"))
    finally:
        print("\n" + "=" * 100 + "\n  TEST SUMMARY\n" + "=" * 100)
        for label, ok in results:
            print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
        print(f"\n  {sum(ok for _, ok in results)}/{len(results)} passed", flush=True)
        for p in procs.values():
            p.kill()


if __name__ == "__main__":
    main()