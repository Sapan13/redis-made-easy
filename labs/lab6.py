"""
Redis course, Lesson 6: Running Redis safely
Shivank Agrawal - Future with Shivank

HOW TO RUN
  This lab starts and crashes its own small Redis servers (ports 6501-6506),
  so you need the redis-server program on your machine, version 7 or later:
         Mac: brew install redis        Ubuntu: sudo apt install redis-server
  pip install redis
  python lab6.py        -> runs every experiment
  python lab6.py 3      -> runs only experiment 3
"""
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import redis
from redis.cluster import RedisCluster

HOST = "127.0.0.1"                          # this computer only, nobody else can connect
running = {}


def version():
    """Installed Redis version, for example (8, 12, 2)."""
    text = subprocess.check_output(["redis-server", "--version"], text=True)
    return tuple(int(n) for n in text.split("v=")[1].split()[0].split("."))


def start(port, *options, folder=None):
    folder = folder or tempfile.mkdtemp(prefix="redis-lab-")
    running[port] = (subprocess.Popen(
        ["redis-server", "--port", str(port), "--bind", HOST, "--dir", folder, "--save", "", *options],
        stdout=subprocess.DEVNULL), folder)
    client = redis.Redis(host=HOST, port=port, decode_responses=True)
    for _ in range(100):
        try:
            if running[port][0].poll() is not None:
                raise RuntimeError("redis-server stopped at once, see its message above")
            client.ping()
            return client
        except redis.exceptions.RedisError:
            time.sleep(0.05)
    raise RuntimeError("redis-server did not start")


def crash(port):
    process, folder = running.pop(port)
    process.kill()                          # like pulling the plug on the program
    process.wait()
    return folder


def crash_and_count():
    """Pull the plug: what is still there?"""
    plans = {
        "no saving": [],
        "snapshot (RDB)": [],
        "log, every second (AOF)": ["--appendonly", "yes", "--appendfsync", "everysec"],
    }
    for name, options in plans.items():
        r = start(6501, *options)
        for i in range(1000):
            r.set(f"order:{i}", "paid")
        if "RDB" in name:
            r.bgsave()
            while r.info("persistence")["rdb_bgsave_in_progress"]:
                time.sleep(0.05)
        for i in range(1000, 1500):         # 500 more orders after the snapshot
            r.set(f"order:{i}", "paid")
        folder = crash(6501)
        r = start(6501, *options, folder=folder)
        print(f"{name:<24}: {r.dbsize()} of 1500 orders came back")
        crash(6501)


def lost_in_failover():
    """The copy that was a moment behind"""
    main = start(6501)
    copy = start(6502, "--replicaof", HOST, "6501")
    while copy.info("replication")["master_link_status"] != "up":
        time.sleep(0.05)
    main.set("order:1", "paid")
    print("copies that confirmed order 1:", main.wait(1, 1000))

    running[6502][0].send_signal(signal.SIGSTOP)        # freeze the copy and cut its link
    main.execute_command("CLIENT", "KILL", "TYPE", "replica")
    main.set("order:2", "paid")
    print("main server says OK to order 2, copies that confirmed:", main.wait(1, 200))
    crash(6501)                             # the main server dies now
    running[6502][0].send_signal(signal.SIGCONT)        # the copy wakes up
    time.sleep(0.2)
    copy.replicaof("NO", "ONE")             # promote it
    print("after failover: order 1 =", copy.get("order:1"), "| order 2 =", copy.get("order:2"))
    crash(6502)


def cluster():
    """Three kitchens share 16,384 slots"""
    options = ["--cluster-enabled", "yes"]
    if version() >= (8, 12):
        # Since 8.12 a cluster needs TLS between its servers, or this switch.
        # Safe here: our servers accept connections only from this computer.
        # In production, use "tls-cluster yes" instead.
        options += ["--cluster-bus-port-protected-mode", "no"]
    for port in (6501, 6502, 6503):
        start(port, *options)
    subprocess.run(["redis-cli", "--cluster", "create", "127.0.0.1:6501", "127.0.0.1:6502",
                    "127.0.0.1:6503", "--cluster-yes"], stdout=subprocess.DEVNULL, check=True)
    time.sleep(1)
    rc = RedisCluster(host=HOST, port=6501, decode_responses=True)
    for key in ("order:78:status", "order:78:items", "{order:78}:status", "{order:78}:items"):
        slot = rc.keyslot(key)
        print(f"{key:<20} slot {slot:>5}  server {rc.nodes_manager.get_node_from_slot(slot).port}")
    home = rc.nodes_manager.get_node_from_slot(rc.keyslot("{order:78}")).port
    one = redis.Redis(host=HOST, port=home, decode_responses=True)
    print("now talking only to server", home)
    for command in (("GET", "order:78:items"), ("MGET", "order:78:status", "order:78:items"),
                    ("MGET", "{order:78}:status", "{order:78}:items")):
        try:
            print(" ".join(command), "->", one.execute_command(*command))
        except redis.exceptions.ResponseError as error:
            print(" ".join(command), "->", type(error).__name__, "-", error)
    for port in (6501, 6502, 6503):
        crash(port)


def big_keys():
    """Find the giant, then remove it gently"""
    r = start(6501)
    for i in range(2000):
        r.set(f"menu:{i}", "x" * 100)

    def fill():                             # one set with 1 million names
        for part in range(10):
            r.eval("for i=1,100000 do redis.call('SADD',KEYS[1],'user:'..(ARGV[1]*100000+i)) end",
                   1, "all:users", part)

    sizes = {}
    fill()
    for key in r.scan_iter(count=500):
        sizes[key] = r.memory_usage(key, samples=100)
    top = sorted(sizes, key=sizes.get, reverse=True)[:2]
    print("biggest keys:", [(k, f"{sizes[k] / 1000:,.1f} KB") for k in top])
    for command in ("DEL", "UNLINK"):
        if not r.exists("all:users"):
            fill()
        begin = time.perf_counter()
        r.execute_command(command, "all:users")
        print(f"{command:<7}: everyone waits {(time.perf_counter() - begin) * 1000:.1f} ms")
    crash(6501)


def hot_keys():
    """Which key is everyone asking for?"""
    r = start(6501, "--maxmemory-policy", "allkeys-lfu")
    pipe = r.pipeline(transaction=False)
    for i in range(500):
        pipe.set(f"menu:{i}", "x")
    for i in range(20_000):
        pipe.get("menu:7" if i % 2 else f"menu:{i % 500}")
    pipe.execute()
    heat = {key: r.object("freq", key) for key in r.scan_iter()}
    print("hottest (LFU score):", sorted(heat.items(), key=lambda x: -x[1])[:3])
    crash(6501)


EXPERIMENTS = [crash_and_count, lost_in_failover, cluster, big_keys, hot_keys]


if __name__ == "__main__":
    if not shutil.which("redis-server"):
        sys.exit("Please install redis-server first (see the top of this file).")
    sys.stdout.reconfigure(line_buffering=True)      # show each line at once
    pick = int(sys.argv[1]) if len(sys.argv) > 1 else None
    try:
        for number, experiment in enumerate(EXPERIMENTS, start=1):
            if pick in (None, number):
                print(f"\n=== {number}. {experiment.__doc__}")
                experiment()
    finally:
        for port in list(running):
            crash(port)
