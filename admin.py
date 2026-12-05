#!/usr/bin/env python3
"""Admin / inspection tool.
  python admin.py status
  python admin.py fault bank-2 vote_no          (modes: vote_no | crash_on_commit | crash_after_decision | none)
  python admin.py fault fileserver vote_no
"""
import sys

from common import *


def print_status():
    print("-" * 100)
    for i in BANK_IDS:
        n = f"bank-{i}"
        try:
            u = call(NS_URL, "lookup", n)
            s = call(u, "status", timeout=2)
            inv = " ".join(f"{t}={c}" for t, c in s["inventory"].items())
            print(f"{n}: UP   leader=bank-{s['leader']}  lamport={s['lamport']:<4} clock_off={s['clock_offset']:+.2f}s "
                  f"txs={s['committed']} in-doubt={s['pending']} fault={s['fault'] or '-'}\n         stock: {inv}")
        except Exception:
            print(f"{n}: DOWN")
    try:
        fs = call(call(NS_URL, "lookup", "fileserver"), "status", timeout=2)
        print(f"fileserver: UP  files={len(fs['files'])} staged={len(fs['pending'])}")
    except Exception:
        print("fileserver: DOWN")
    print("-" * 100, flush=True)


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "fault":
        target, mode = sys.argv[2], sys.argv[3]
        print(call(call(NS_URL, "lookup", target), "set_fault", mode))
    else:
        print_status()
