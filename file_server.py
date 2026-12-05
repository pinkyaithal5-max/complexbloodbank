#!/usr/bin/env python3
"""DISTRIBUTED FILE SERVICE.
Remote upload/download/read/write/append/list, plus a Two-Phase-Commit PARTICIPANT:
a transfer receipt is only written if the blood-stock transaction commits."""
import argparse
import json
import os
import threading
import time

from common import *


class FileService:
    def __init__(self, root):
        self.root = root
        self.pend_dir = os.path.join(root, ".pending")
        os.makedirs(self.pend_dir, exist_ok=True)
        self.lock = threading.RLock()
        self.lamport = LamportClock()
        self._log = Logger("fileserver", self.lamport, time.time, os.path.join(LOG_DIR, "fileserver.log"))
        self.fault = None

    # ---------- plain file operations ----------
    def _p(self, name):
        name = os.path.basename(name)
        if not name or name.startswith("."):
            raise ValueError("bad file name")
        return os.path.join(self.root, name)

    def upload(self, name, text):
        with self.lock, open(self._p(name), "w") as f:
            f.write(text)
        self._log(f"UPLOAD {name} ({len(text)} bytes)")
        return True

    def download(self, name):
        with self.lock:
            p = self._p(name)
            return open(p).read() if os.path.exists(p) else ""

    def read(self, name, offset, length):
        return self.download(name)[offset:offset + length]

    def write(self, name, offset, text):
        with self.lock:
            data = self.download(name)
            data = data.ljust(offset)[:offset] + text + data[offset + len(text):]
            open(self._p(name), "w").write(data)
        self._log(f"WRITE {name} @ {offset}")
        return True

    def append(self, name, text):
        with self.lock, open(self._p(name), "a") as f:
            f.write(text if text.endswith("\n") else text + "\n")
        return True

    def delete(self, name):
        with self.lock:
            p = self._p(name)
            if os.path.exists(p):
                os.remove(p)
        return True

    def list_files(self):
        with self.lock:
            return sorted(f for f in os.listdir(self.root) if not f.startswith("."))

    # ---------- Two-Phase Commit participant ----------
    def tpc_prepare(self, lc, tx, name, text, coord):
        self.lamport.update(lc)
        if self.fault == "vote_no":
            self._log(f"2PC PREPARE {tx}: voting NO (injected fault)")
            return "NO:fileserver injected fault"
        try:
            self._p(name)
        except ValueError:
            return "NO:bad file name"
        with self.lock, open(os.path.join(self.pend_dir, tx + ".json"), "w") as f:
            json.dump({"tx": tx, "name": name, "text": text, "coord": coord, "since": time.time()}, f)
            f.flush()
            os.fsync(f.fileno())
        self._log(f"2PC PREPARE {tx}: voting YES (receipt {name} staged)")
        return "YES"

    def tpc_commit(self, lc, tx):
        self.lamport.update(lc)
        if self.fault == "crash_on_commit":
            self._log("fault injected: crashing on COMMIT")
            os._exit(1)
        with self.lock:
            path = os.path.join(self.pend_dir, tx + ".json")
            if not os.path.exists(path):
                return True                    # already committed (idempotent)
            p = json.load(open(path))
            open(self._p(p["name"]), "w").write(p["text"])
            os.remove(path)
        self._log(f"2PC COMMIT {tx}: receipt {p['name']} written")
        return True

    def tpc_abort(self, lc, tx):
        self.lamport.update(lc)
        with self.lock:
            path = os.path.join(self.pend_dir, tx + ".json")
            if os.path.exists(path):
                os.remove(path)
                self._log(f"2PC ABORT {tx}: staged receipt discarded")
        return True

    # ---------- failure handling ----------
    def set_fault(self, mode):
        self.fault = None if mode in ("", "none") else mode
        self._log(f"fault mode = {self.fault}")
        return True

    def status(self):
        return {"files": self.list_files(), "pending": os.listdir(self.pend_dir), "fault": self.fault or ""}

    def _ask_status(self, tx, coord):
        try:
            banks = call(NS_URL, "list_names", "bank-")
        except Exception:
            return None
        first = f"bank-{coord}"
        for n in [first] + [b for b in banks if b != first]:
            if n not in banks:
                continue
            try:
                s = call(banks[n], "tx_status", self.lamport.tick(), tx, timeout=2)
            except Exception:
                continue
            if s in ("commit", "abort"):
                return s
            if n == first and s == "pending":
                return None
        return None

    def resolver_loop(self):
        """Recovery: staged receipts whose outcome never arrived are resolved by asking the banks."""
        while True:
            time.sleep(2)
            for fn in os.listdir(self.pend_dir):
                try:
                    p = json.load(open(os.path.join(self.pend_dir, fn)))
                except Exception:
                    continue
                if time.time() - p["since"] < RESOLVE_AGE:
                    continue
                s = self._ask_status(p["tx"], p["coord"])
                if s == "commit":
                    self._log(f"in-doubt {p['tx']} resolved -> COMMIT")
                    self.tpc_commit(0, p["tx"])
                elif s == "abort":
                    self._log(f"in-doubt {p['tx']} resolved -> ABORT")
                    self.tpc_abort(0, p["tx"])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=FILE_SERVER_PORT)
    args = ap.parse_args()
    svc = FileService(os.path.join(DATA_DIR, "fileserver"))
    server = ThreadedXMLRPCServer(args.port)
    server.register_instance(svc)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    for _ in range(30):                                   # register in the name service
        try:
            call(NS_URL, "register", "fileserver", url(args.port))
            break
        except Exception:
            time.sleep(1)
    svc._log(f"File server up on {url(args.port)}")
    threading.Thread(target=svc.resolver_loop, daemon=True).start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
