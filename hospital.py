#!/usr/bin/env python3
"""HOSPITAL CLIENT. Looks banks up in the name service, syncs its clock with Cristian's
algorithm, stamps messages with a Lamport clock, and fails over to another bank if one is down.

  python hospital.py --name H1 request O- 1 [--bank 2]
  python hospital.py --name H1 donate  A+ 3
  python hospital.py --name H1 inventory
  python hospital.py --name H1 receipts [receipt_file]
"""
import argparse
import os
import random
import time
import uuid

from common import *


class Hospital:
    def __init__(self, name, skew=0.0):
        self.name, self.offset = name, skew
        self.lamport = LamportClock()
        self._log = Logger(name, self.lamport, self.now, os.path.join(LOG_DIR, f"{name}.log"))

    def now(self):
        return time.time() + self.offset

    def cristian_sync(self):
        """Cristian's algorithm: T_new = T_server + RTT/2."""
        t0 = self.now()
        server_time = call(NS_URL, "get_time")
        t1 = self.now()
        err = (server_time + (t1 - t0) / 2) - t1
        self.offset += err
        self._log(f"CRISTIAN: RTT={(t1 - t0) * 1000:.1f}ms, my clock was off by {-err:+.3f}s -> corrected")
        return err

    def _banks(self, prefer=None):
        names = call(NS_URL, "list_names", "bank-")
        items = list(names.items())
        random.shuffle(items)
        if prefer:
            items.sort(key=lambda kv: kv[0] != f"bank-{prefer}")
        return items

    def _rpc_with_failover(self, method, args, prefer=None, retries=4, timeout=60):
        last = None
        for _ in range(retries):
            for name, u in self._banks(prefer):
                self._log(f"-> {name}.{method}{args}")
                try:
                    r = call(u, method, self.lamport.tick(), self.name, *args, timeout=timeout)
                except Exception as e:
                    self._log(f"{name} unreachable ({type(e).__name__}) -> failing over")
                    continue
                self.lamport.update(r.get("lc", 0))
                if r.get("ok") or not r.get("retry"):
                    return r
                last = r
            time.sleep(1.5)
        return last or {"ok": False, "reason": "no bank reachable"}

    def request(self, btype, units, bank=None):
        req_id = uuid.uuid4().hex[:10]                 # idempotency key for safe retries
        r = self._rpc_with_failover("request_blood", (btype, units, req_id), bank)
        if r.get("ok"):
            self._log(f"GRANTED {units} x {btype} (tx {r['tx']}, via {r.get('coordinator')})")
        else:
            self._log(f"DENIED  {units} x {btype}: {r.get('reason')}")
        return r

    def donate(self, btype, units):
        r = self._rpc_with_failover("donate", (btype, units))
        self._log(f"DONATION {'accepted' if r.get('ok') else 'failed: ' + str(r.get('reason'))}")
        return r

    def inventory(self):
        for name, u in self._banks():
            try:
                return call(u, "get_inventory", self.lamport.tick())
            except Exception:
                continue
        return {}


if __name__ == "__main__":
    import os
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", default="Hospital-1")
    ap.add_argument("--skew", type=float, default=random.uniform(-6, 6), help="simulated clock error")
    ap.add_argument("--bank", type=int, help="preferred bank id")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for c in ("request", "donate"):
        p = sub.add_parser(c)
        p.add_argument("type")
        p.add_argument("units", type=int)
    sub.add_parser("inventory")
    r = sub.add_parser("receipts")
    r.add_argument("file", nargs="?")
    a = ap.parse_args()

    h = Hospital(a.name, a.skew)
    h.cristian_sync()
    if a.cmd == "request":
        h.request(a.type, a.units, a.bank)
    elif a.cmd == "donate":
        h.donate(a.type, a.units)
    elif a.cmd == "inventory":
        print(h.inventory())
    elif a.cmd == "receipts":
        fs = call(NS_URL, "lookup", "fileserver")
        if a.file:
            print(call(fs, "download", a.file))
        else:
            print("\n".join(call(fs, "list_files")))
