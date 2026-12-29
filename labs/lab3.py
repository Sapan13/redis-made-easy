"""
Redis course, Lesson 3: Caching
Shivank Agrawal - Future with Shivank

HOW TO RUN
  1. Start a practice Redis (this lab deletes everything in it):
         docker run --rm -p 6399:6379 redis:8.10
  2. pip install redis
  3. python lab3.py        -> runs every experiment
     python lab3.py 3      -> runs only experiment 3
"""
import json
import math
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import redis

r = redis.Redis(host="localhost", port=6399, decode_responses=True, max_connections=300)
db_calls = 0


def database(dish_id):
    """Our slow database: every question takes 50 ms."""
    global db_calls
    db_calls += 1
    time.sleep(0.05)
    if dish_id > 1000:
        return None                       # no such dish
    return {"id": dish_id, "name": f"Dish {dish_id}", "price": 100 + dish_id}


def get_dish(dish_id):
    key = f"dish:{dish_id}"
    saved = r.get(key)                    # 1. look on the counter
    if saved is not None:
        return json.loads(saved)          # hit: done
    dish = database(dish_id)              # 2. miss: go to the store room
    ttl = 600 + random.randint(0, 60) if dish else 30
    r.set(key, json.dumps(dish), ex=ttl)  # 3. leave a copy for the next person
    return dish


def cache_aside():
    """Same question 100 times"""
    global db_calls
    db_calls = 0
    start = time.perf_counter()
    get_dish(7)
    first = (time.perf_counter() - start) * 1000
    start = time.perf_counter()
    for _ in range(99):
        get_dish(7)
    rest = (time.perf_counter() - start) * 1000 / 99
    print(f"first request : {first:.1f} ms")
    print(f"next 99       : {rest:.2f} ms each")
    print("database calls:", db_calls)


def missing_items():
    """Asking 50 times for a dish that does not exist"""
    global db_calls
    db_calls = 0
    for _ in range(50):
        if r.get("dish:9999") is None:
            database(9999)                # forgets the "no" every time
    print("without saving 'no' :", db_calls, "database calls")
    db_calls = 0
    for _ in range(50):
        get_dish(9999)                    # saves null for 30 seconds
    print("saving 'no' for 30s :", db_calls, "database call")


def get_with_lock(dish_id):
    key, lock, token = f"dish:{dish_id}", f"lock:dish:{dish_id}", uuid4().hex
    for _ in range(100):
        saved = r.get(key)
        if saved is not None:
            return json.loads(saved)
        if r.set(lock, token, nx=True, ex=10):        # only one winner
            try:
                saved = r.get(key)                    # did someone finish just now?
                if saved is not None:
                    return json.loads(saved)
                dish = database(dish_id)
                r.set(key, json.dumps(dish), ex=600)
                return dish
            finally:
                unlock(keys=[lock], args=[token])     # only if it is still ours
        time.sleep(0.01)                              # others wait, then look again
    raise TimeoutError("still being prepared, please retry")


unlock = r.register_script("""
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0""")


def stampede():
    """200 people ask at the moment a popular key expires"""
    global db_calls
    for name, reader in (("no protection", get_dish), ("one rebuilds", get_with_lock)):
        r.delete("dish:7")
        db_calls = 0
        with ThreadPoolExecutor(200) as pool:
            list(pool.map(reader, [7] * 200))
        print(f"{name:<14}: {db_calls} database calls")


def early_refresh():
    """Refresh a little early, by luck, before the key dies"""
    ttl, rebuild_seconds, readers = 60, 0.2, 100   # 100 reads each second
    for beta in (0, 1, 3):
        refreshed_at = []
        for _ in range(300):                       # 300 lifetimes of the key
            now = 0.0
            while now < ttl:
                early_by = -rebuild_seconds * beta * math.log(1 - random.random())
                if now + early_by >= ttl:
                    break                          # this reader refreshes it
                now += 1 / readers
            refreshed_at.append(max(0, ttl - now))
        safe = sum(left > 0 for left in refreshed_at) / 3
        average = sum(refreshed_at) / len(refreshed_at)
        print(f"beta {beta}: refreshed before expiry {safe:.0f}% of the time, "
              f"{average:.2f} s early on average")


def versions():
    """Change one number, and every old menu copy is ignored"""
    r.set("shop:5:version", 1)

    def page_key(page):
        return f"shop:5:v{r.get('shop:5:version')}:page:{page}"

    for page in range(1, 4):
        r.set(page_key(page), f"old page {page}", ex=600)
    print("before:", r.get(page_key(2)))
    r.incr("shop:5:version")                       # owner edits the menu
    print("after :", r.get(page_key(2)), "-> miss, so it is rebuilt")
    print("old copies wait for their TTL:", len(r.keys("shop:5:v1:*")))


def scan_pollution():
    """LRU or LFU when a report reads 50,000 rare keys?"""
    old = r.config_get("maxmemory*")
    for policy in ("allkeys-lru", "allkeys-lfu"):
        r.flushdb()
        r.config_set("maxmemory-policy", policy)
        r.config_set("maxmemory", r.info("memory")["used_memory"] + 6_000_000)
        value = "x" * 1000
        pipe = r.pipeline(transaction=False)
        for i in range(1000):
            pipe.set(f"popular:{i}", value)
        pipe.execute()
        for _ in range(60):                        # popular dishes are read a lot
            for i in range(1000):
                pipe.get(f"popular:{i}")
                if i % 100 == 99:
                    pipe.execute()
        for i in range(50_000):                    # a report touches rare dishes once
            pipe.set(f"rare:{i}", value)
            if i % 100 == 99:
                pipe.execute()
        alive = r.exists(*[f"popular:{i}" for i in range(1000)])
        print(f"{policy}: {alive} of 1000 popular dishes survived")
    r.config_set("maxmemory", old["maxmemory"])
    r.config_set("maxmemory-policy", old["maxmemory-policy"])


def tracking():
    """Redis tells an app: 'your copy is old'"""
    app = redis.Redis(host="localhost", port=6399, protocol=3, decode_responses=True)
    talk = app.connection_pool.get_connection()
    talk.send_command("CLIENT", "TRACKING", "ON")
    print("tracking :", talk.read_response())
    r.set("fees", "20")
    talk.send_command("GET", "fees")
    print("app reads:", talk.read_response(), "and keeps a copy in its own memory")
    messages = []
    talk._parser.set_invalidation_push_handler(lambda m: messages.append(m))
    r.set("fees", "25")                            # someone else changes it
    time.sleep(0.05)
    talk.send_command("PING")
    talk.read_response()
    print("Redis says:", messages[0])


EXPERIMENTS = [cache_aside, missing_items, stampede, early_refresh,
               versions, scan_pollution, tracking]


if __name__ == "__main__":
    pick = int(sys.argv[1]) if len(sys.argv) > 1 else None
    for number, experiment in enumerate(EXPERIMENTS, start=1):
        if pick in (None, number):
            print(f"\n=== {number}. {experiment.__doc__.strip().splitlines()[0]}")
            r.flushdb()
            experiment()
