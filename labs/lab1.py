"""
Redis course, Lesson 1: How Redis works
Shivank Agrawal - Future with Shivank

HOW TO RUN
  1. Start a practice Redis (never use a real one, this lab wipes it):
         docker run --rm -p 6399:6379 redis:8.10
  2. pip install redis
  3. python lab1.py          -> runs all 7 experiments
     python lab1.py 3        -> runs only experiment 3
"""
import sys
import threading
import time

import redis

r = redis.Redis(host="localhost", port=6399, decode_responses=True)


def exp1_pipeline():
    """10,000 orders: one trip each, versus 100 orders per trip."""
    start = time.perf_counter()
    for i in range(10_000):
        r.set(f"order:{i}", "placed")
    one_by_one = time.perf_counter() - start

    start = time.perf_counter()
    pipe = r.pipeline(transaction=False)      # only batching, no MULTI/EXEC
    for i in range(10_000):
        pipe.set(f"order:{i}", "placed")
        if (i + 1) % 100 == 0:                # send 100 commands together
            pipe.execute()
    batched = time.perf_counter() - start

    print(f"one by one : {one_by_one:.2f} s")
    print(f"pipelined  : {batched:.2f} s  ({one_by_one / batched:.0f}x faster)")


def exp2_lost_update():
    """20 workers each add 100 likes. The right answer is 2,000."""
    def unsafe():
        for _ in range(100):
            likes = int(r.get("likes:unsafe"))   # step 1: read
            r.set("likes:unsafe", likes + 1)     # step 2: write (gap!)

    def safe():
        for _ in range(100):
            r.incr("likes:safe")                 # read + add + write in one step

    r.set("likes:unsafe", 0)
    r.set("likes:safe", 0)
    for job in (unsafe, safe):
        workers = [threading.Thread(target=job) for _ in range(20)]
        [w.start() for w in workers]
        [w.join() for w in workers]
    print("GET then SET :", r.get("likes:unsafe"), "likes (expected 2000)")
    print("INCR         :", r.get("likes:safe"), "likes (expected 2000)")


def exp3_slow_command():
    """How long does a tiny GET wait while KEYS or SCAN is walking 1M keys?"""
    r.flushdb()
    r.eval("for i=1,1000000 do redis.call('SET','rider:'..i,'x') end", 0)
    r.set("menu:7", "Paneer Roll")

    def worst_get_while(slow_job):
        other = redis.Redis(host="localhost", port=6399, decode_responses=True)
        done = threading.Event()

        def run():
            slow_job(other)
            done.set()

        t = threading.Thread(target=run)
        t.start()
        worst = 0
        while not done.is_set():
            start = time.perf_counter()
            r.get("menu:7")
            worst = max(worst, time.perf_counter() - start)
        t.join()
        return worst * 1000

    # The pattern matches nothing, so we time the walk and not the reply.
    keys_ms = worst_get_while(lambda c: c.keys("nomatch:*"))
    scan_ms = worst_get_while(lambda c: list(c.scan_iter("nomatch:*", count=1000)))
    print(f"slowest GET during KEYS : {keys_ms:.0f} ms")
    print(f"slowest GET during SCAN : {scan_ms:.1f} ms")


def exp4_encodings():
    """Same data type outside, different packing inside."""
    r.delete("cart:1", "cart:2", "ids")
    r.hset("cart:1", mapping={f"item{i}": 1 for i in range(512)})
    print("hash, 512 fields :", r.object("encoding", "cart:1"))
    r.hset("cart:1", "item512", 1)
    print("hash, 513 fields :", r.object("encoding", "cart:1"))
    r.hdel("cart:1", *[f"item{i}" for i in range(500)])
    print("back to 13 fields:", r.object("encoding", "cart:1"), "(no way back)")

    r.hset("cart:2", "note", "x" * 65)
    print("1 field, 65 bytes:", r.object("encoding", "cart:2"))

    r.sadd("ids", 1, 2, 3)
    print("set of numbers   :", r.object("encoding", "ids"))
    r.sadd("ids", "vip")
    print("add one word     :", r.object("encoding", "ids"))


def exp5_ttl():
    """Which writes keep the timer, and which ones silently kill it?"""
    def ttl(label):
        print(f"{label:<28}TTL = {r.ttl('otp:42')}")

    r.set("otp:42", "1", ex=300);          ttl("SET ... EX 300")
    r.incr("otp:42");                      ttl("INCR")
    r.set("otp:42", "9", keepttl=True);    ttl("SET ... KEEPTTL")
    r.set("otp:42", "9");                  ttl("plain SET")
    r.expire("otp:42", 300);               ttl("EXPIRE 300")
    r.persist("otp:42");                   ttl("PERSIST")
    print("missing key                 TTL =", r.ttl("no:such:key"))


def exp6_memory():
    """100,000 riders with 4 small facts each: 4 keys, or 1 hash?"""
    facts = {"name": "Ravi", "city": "Pune", "bike": "EV", "stars": "4.8"}

    def used():
        return r.info("memory")["used_memory"]

    def load(add_rider):
        r.flushdb()
        before = used()
        pipe = r.pipeline(transaction=False)
        for i in range(100_000):
            add_rider(pipe, i)
            if i % 1000 == 999:
                pipe.execute()
        return (used() - before) / 1e6

    def many_keys(pipe, i):
        for field, value in facts.items():
            pipe.set(f"rider:{i}:{field}", value)

    keys_mb = load(many_keys)
    hash_mb = load(lambda pipe, i: pipe.hset(f"rider:{i}", mapping=facts))
    print(f"4 keys per rider : {keys_mb:.0f} MB")
    print(f"1 hash per rider : {hash_mb:.0f} MB")


def exp7_full_memory():
    """Fill Redis past its limit under two different rules."""
    old = r.config_get("maxmemory*")
    for policy in ("noeviction", "allkeys-lru"):
        r.flushdb()
        r.config_set("maxmemory-policy", policy)
        r.config_set("maxmemory", r.info("memory")["used_memory"] + 10_000_000)
        saved = 0
        try:
            for i in range(20_000):
                r.set(f"photo:{i}", "x" * 1000)
                saved += 1
            print(f"{policy:<12}: all {saved} writes OK, only {r.dbsize()} keys remain")
        except redis.exceptions.ResponseError as error:
            print(f"{policy:<12}: write {saved + 1} failed -> {error}")
            print(" " * 14 + "reads still work:", r.get("photo:0")[:3] + "...")
    r.config_set("maxmemory", old["maxmemory"])
    r.config_set("maxmemory-policy", old["maxmemory-policy"])


EXPERIMENTS = [exp1_pipeline, exp2_lost_update, exp3_slow_command,
               exp4_encodings, exp5_ttl, exp6_memory, exp7_full_memory]

if __name__ == "__main__":
    chosen = int(sys.argv[1]) if len(sys.argv) > 1 else None
    for number, experiment in enumerate(EXPERIMENTS, start=1):
        if chosen in (None, number):
            print(f"\n=== Experiment {number}: {experiment.__doc__}")
            experiment()
    r.flushdb()
