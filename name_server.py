#!/usr/bin/env python3
"""NAME SERVICE (+ reference time server for Cristian's algorithm).
Nodes register by name; clients look services up by name instead of hard-coding addresses."""
import threading
import time

from common import *


class NameService:
    def __init__(self):
        self.registry = {}
        self.lock = threading.Lock()
        self.lamport = LamportClock()
        self._log = Logger("nameserver", self.lamport)

    def register(self, name, address):
        with self.lock:
            self.registry[name] = address
        self._log(f"REGISTER {name} -> {address}")
        return True

    def unregister(self, name):
        with self.lock:
            self.registry.pop(name, None)
        self._log(f"UNREGISTER {name}")
        return True

    def lookup(self, name):
        with self.lock:
            return self.registry.get(name, "")

    def list_names(self, prefix=""):
        with self.lock:
            return {n: a for n, a in self.registry.items() if n.startswith(prefix)}

    def get_time(self):
        """Reference clock served to clients running Cristian's algorithm."""
        return time.time()


if __name__ == "__main__":
    server = ThreadedXMLRPCServer(NAME_SERVER_PORT)
    server.register_instance(NameService())
    print(f"Name server listening on {NS_URL}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
