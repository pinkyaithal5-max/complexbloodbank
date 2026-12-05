"""Shared configuration, RPC helpers, Lamport clock and logger for every node."""
import os
import socketserver
import threading
import time
import xmlrpc.client
import xmlrpc.server

HOST = "127.0.0.1"
NAME_SERVER_PORT = 9000
FILE_SERVER_PORT = 9001
BANK_BASE_PORT = 9100            # bank-N listens on 9100 + N
CLUSTER_SIZE = 3                 # number of blood-bank replicas
BANK_IDS = list(range(1, CLUSTER_SIZE + 1))
QUORUM = CLUSTER_SIZE // 2 + 1   # majority

NS_URL = f"http://{HOST}:{NAME_SERVER_PORT}"

DATA_DIR = os.environ.get("BB_DATA_DIR", "data")
LOG_DIR = os.environ.get("BB_LOG_DIR", "logs")

# Initial (replicated) stock of every bank. O- has a single unit on purpose,
# so "two hospitals want the last unit" is easy to demonstrate.
DEFAULT_STOCK = {"O-": 1, "O+": 10, "A+": 8, "A-": 3,
                 "B+": 6, "B-": 2, "AB+": 4, "AB-": 2}

RPC_TIMEOUT = 5
HEARTBEAT_INTERVAL = 1.0
ELECTION_WAIT = 4.0
BERKELEY_INTERVAL = 10.0
RESOLVE_AGE = 4.0                # seconds a tx may stay in-doubt before we ask around


def url(port, host=HOST):
    return f"http://{host}:{port}"


class _TimeoutTransport(xmlrpc.client.Transport):
    def __init__(self, timeout):
        super().__init__()
        self._timeout = timeout

    def make_connection(self, host):
        conn = super().make_connection(host)
        conn.timeout = self._timeout
        return conn


def call(target_url, method, *args, timeout=RPC_TIMEOUT):
    """One remote procedure call (request-reply). A fresh proxy per call keeps it thread-safe."""
    proxy = xmlrpc.client.ServerProxy(target_url, transport=_TimeoutTransport(timeout),
                                      allow_none=True)
    return getattr(proxy, method)(*args)


class ThreadedXMLRPCServer(socketserver.ThreadingMixIn, xmlrpc.server.SimpleXMLRPCServer):
    daemon_threads = True
    request_queue_size = 64

    def __init__(self, port, host=HOST):
        super().__init__((host, port), logRequests=False, allow_none=True)


class LamportClock:
    """Logical clock: tick on local/send events, max(local, remote)+1 on receive."""

    def __init__(self):
        self._t = 0
        self._lock = threading.Lock()

    def tick(self):
        with self._lock:
            self._t += 1
            return self._t

    def update(self, remote):
        with self._lock:
            self._t = max(self._t, int(remote or 0)) + 1
            return self._t

    @property
    def value(self):
        return self._t


_print_lock = threading.Lock()


class Logger:
    """Prints  [synced wall-clock] [node] [L=lamport] message  and mirrors it to a file."""

    def __init__(self, name, lamport, clock_fn=time.time, logfile=None):
        self.name, self.lamport, self.clock_fn, self.logfile = name, lamport, clock_fn, logfile
        if logfile:
            os.makedirs(os.path.dirname(logfile), exist_ok=True)

    def __call__(self, msg):
        ts = self.clock_fn()
        line = (f"[{time.strftime('%H:%M:%S', time.localtime(ts))}.{int((ts % 1) * 1000):03d}] "
                f"[{self.name:<10}] [L={self.lamport.value:<4}] {msg}")
        with _print_lock:
            print(line, flush=True)
            if self.logfile:
                with open(self.logfile, "a") as f:
                    f.write(line + "\n")
