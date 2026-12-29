"""
Redis course, Lesson 7: Choosing the right tool
Shivank Agrawal - Future with Shivank

HOW TO RUN
  1. Start a practice Redis (this lab deletes everything in it):
         docker run --rm -p 6399:6379 redis:8.10
  2. pip install redis
  3. python lab7.py        -> runs every experiment
     python lab7.py 3      -> runs only experiment 3
"""
import sqlite3
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import redis

r = redis.Redis(host="localhost", port=6399, decode_responses=True)
FILE = "file:seats?mode=memory&cache=shared"
keep_open = sqlite3.connect(FILE, uri=True, check_same_thread=False)   # a real SQL database


def new_seat():
    keep_open.executescript("""
        DROP TABLE IF EXISTS seats;
        CREATE TABLE seats(id TEXT PRIMARY KEY, owner TEXT, version INT);
        INSERT INTO seats VALUES ('A1', NULL, 0);""")
    r.flushdb()


def owner():
    return keep_open.execute("SELECT owner FROM seats WHERE id='A1'").fetchone()[0]


def redis_lock_alone():
    """A lock that ran out while its owner was asleep"""
    new_seat()

    def book(user, freeze):
        while not r.set("lock:A1", user, nx=True, px=100):
            time.sleep(0.01)
        seat = keep_open.execute("SELECT owner FROM seats WHERE id='A1'").fetchone()[0]
        time.sleep(freeze)                             # asha's server freezes here
        if seat is None:
            keep_open.execute("UPDATE seats SET owner=? WHERE id='A1'", (user,))
            return f"{user}: booked!"
        return f"{user}: sorry, taken"

    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(book, "asha", 0.2)
        time.sleep(0.02)
        second = pool.submit(book, "ravi", 0)
        print(second.result(), "|", first.result())
    print("seat belongs to:", owner(), "<- two people were told 'booked!'")


def database_decides():
    """Let the database check and change in one sentence"""
    new_seat()

    def book(user, freeze):
        time.sleep(freeze)
        done = keep_open.execute(
            "UPDATE seats SET owner=? WHERE id='A1' AND owner IS NULL", (user,)).rowcount
        return f"{user}: booked!" if done == 1 else f"{user}: sorry, taken"

    print(book("ravi", 0), "|", book("asha", 0.2))
    print("seat belongs to:", owner())


def version_check():
    """Optimistic: go ahead, but check nobody was faster"""
    new_seat()
    seen = keep_open.execute("SELECT version FROM seats WHERE id='A1'").fetchone()[0]
    print("asha and ravi both read version", seen)
    for user in ("ravi", "asha"):
        done = keep_open.execute(
            "UPDATE seats SET owner=?, version=version+1 WHERE id='A1' AND version=?",
            (user, seen)).rowcount
        print(f"{user}: rows changed = {done}")


def three_ways_to_send():
    """The reader was asleep. What does it find later?"""
    r.xgroup_create("stream", "team", id="0", mkstream=True)
    r.publish("channel", "order 77")
    r.rpush("list", "order 77")
    r.xadd("stream", {"order": 77})
    late = r.pubsub()
    late.subscribe("channel")
    late.get_message(timeout=0.2)
    print("Pub/Sub, late reader   :", late.get_message(timeout=0.2))
    print("list, first reader     :", r.lpop("list"), "| second reader:", r.lpop("list"))
    print("stream, team reader    :", r.xreadgroup("team", "a", {"stream": ">"})[0][1][0][1])
    print("stream, read it again  :", r.xrange("stream")[0][1])


EXPERIMENTS = [redis_lock_alone, database_decides, version_check, three_ways_to_send]


if __name__ == "__main__":
    pick = int(sys.argv[1]) if len(sys.argv) > 1 else None
    for number, experiment in enumerate(EXPERIMENTS, start=1):
        if pick in (None, number):
            print(f"\n=== {number}. {experiment.__doc__.strip().splitlines()[0]}")
            r.flushdb()
            experiment()
