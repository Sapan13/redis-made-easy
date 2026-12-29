"""
Redis course, Lesson 5: Live features
Shivank Agrawal - Future with Shivank

HOW TO RUN
  1. Start a practice Redis (this lab deletes everything in it):
         docker run --rm -p 6399:6379 redis:8.10
  2. pip install redis
  3. python lab5.py        -> runs every experiment
     python lab5.py 3      -> runs only experiment 3
"""
import random
import sys
import threading
import time

import redis

r = redis.Redis(host="localhost", port=6399, decode_responses=True)


def leaderboard():
    """Top riders, my rank, and the people around me"""
    random.seed(7)
    r.zadd("board", {f"rider{i}": random.randint(1, 10_000) for i in range(100_000)})
    print("top 3          :", r.zrange("board", 0, 2, desc=True, withscores=True))
    rank = r.zrevrank("board", "rider42")
    print("rider42 is     : #" + str(rank + 1), "of", r.zcard("board"))
    print("neighbours     :", r.zrange("board", rank - 2, rank + 2, desc=True))
    start = time.perf_counter()
    for _ in range(1000):
        r.zincrby("board", 1, "rider42")
        r.zrevrank("board", "rider42")
    ms = (time.perf_counter() - start)
    print(f"update + rank  : {ms:.2f} ms per rider, network included")


def ties():
    """Same points: who got there first?"""
    END = 2_000_000_000                       # a moment far in the future (seconds)

    def score(points, reached_at):
        return points * 10_000_000_000 + (END - reached_at)

    r.zadd("fair", {"asha": score(50, 1_798_000_900),
                    "ravi": score(50, 1_798_000_100),    # reached 50 earlier
                    "zoya": score(49, 1_798_000_000)})
    for name, value in r.zrange("fair", 0, -1, desc=True, withscores=True):
        print(f"{name}: {int(value) // 10_000_000_000} points")
    print("same place for ties:", 1 + r.zcount("fair", score(51, END), "+inf"), "(everyone on 50)")
    print("biggest safe whole number in a score: 2^53 =", 2 ** 53)


def missed_message():
    """Pub/Sub does not wait for you"""
    print("nobody listening :", r.publish("order:77", "cooking"), "people heard it")
    phone = r.pubsub()
    phone.subscribe("order:77")
    phone.get_message(timeout=1)              # the "you are subscribed" message
    print("phone listening  :", r.publish("order:77", "on the way"), "person heard it")
    print("phone received   :", phone.get_message(timeout=1)["data"])
    phone.close()
    r.publish("order:77", "delivered")
    print("phone closed     : 'delivered' is lost")


def store_then_notify():
    """Save first, then ring the bell"""
    def update(status):
        with r.pipeline() as p:
            p.xadd("order:77:log", {"status": status}, maxlen=100)
            p.publish("order:77", "new")
            p.execute()

    update("cooking")
    last_seen = r.xrevrange("order:77:log", count=1)[0][0]
    print("phone saw 'cooking', then lost its network")
    update("on the way")
    update("delivered")
    missed = r.xrange("order:77:log", min="(" + last_seen)
    print("after reconnect it asks for the rest:", [d["status"] for _, d in missed])


def consumer_groups():
    """Two teams, one crash, nothing lost"""
    for team in ("kitchen", "analytics"):
        r.xgroup_create("orders", team, id="0", mkstream=True)
    for order in range(1, 7):
        r.xadd("orders", {"order": order})

    def take(team, worker, n):
        reply = r.xreadgroup(team, worker, {"orders": ">"}, count=n)
        return reply[0][1] if reply else []

    ravi = take("kitchen", "ravi", 3)
    meena = take("kitchen", "meena", 3)
    print("ravi got :", [d["order"] for _, d in ravi], "| meena got:", [d["order"] for _, d in meena])
    print("analytics gets its own copy:", [d["order"] for _, d in take("analytics", "bot", 9)])
    r.xack("orders", "kitchen", *[i for i, _ in meena])
    print("ravi crashes. pending:", r.xpending("orders", "kitchen")["pending"])
    time.sleep(0.06)
    _, rescued, _ = r.xautoclaim("orders", "kitchen", "meena", min_idle_time=50)
    print("meena rescues:", [d["order"] for _, d in rescued])
    r.xack("orders", "kitchen", *[i for i, _ in rescued])
    print("pending now  :", r.xpending("orders", "kitchen")["pending"])


def riders_nearby():
    """Nearby, and still online"""
    here = (77.6200, 12.9400)
    now = 1000
    for name, lon, lat, seen in (("ravi", 77.6210, 12.9410, 995), ("meena", 77.6300, 12.9450, 998),
                                 ("john", 77.6202, 12.9402, 700), ("zoya", 77.7500, 12.9900, 999)):
        r.geoadd("riders", (lon, lat, name))
        r.zadd("riders:seen", {name: seen})
    near = r.geosearch("riders", longitude=here[0], latitude=here[1], radius=3, unit="km",
                       sort="ASC", withdist=True)
    print("on the map within 3 km:", near)
    seen = r.zmscore("riders:seen", [n for n, _ in near])
    print("seen in last 30 s     :", [n for (n, _), s in zip(near, seen) if now - s <= 30])
    gone = r.zrange("riders:seen", "-inf", now - 60, byscore=True)
    r.zrem("riders", *gone)
    r.zrem("riders:seen", *gone)
    print("cleaned up            :", gone)


def activity():
    """Daily, weekly, came back, streak"""
    days = {"mon": [1, 2, 3, 5], "tue": [2, 3, 5], "wed": [3, 5, 8]}
    for day, users in days.items():
        for user in users:
            r.setbit(f"on:{day}", user, 1)
            r.pfadd(f"seen:{day}", user)
    print("each day         :", [r.bitcount(f"on:{d}") for d in days])
    keys = [f"on:{d}" for d in days]
    r.bitop("OR", "any", *keys)
    r.bitop("AND", "all", *keys)
    print("any of 3 days    :", r.bitcount("any"), "| rough count:", r.pfcount(*[f"seen:{d}" for d in days]))
    print("all 3 days       :", r.bitcount("all"))
    r.bitop("AND", "back", "on:mon", "on:tue")
    print("Mon users back Tue:", f"{r.bitcount('back')} of {r.bitcount('on:mon')} = {r.bitcount('back') / r.bitcount('on:mon'):.0%}")
    streak = 0
    for day in ("wed", "tue", "mon"):
        if not r.getbit(f"on:{day}", 5):
            break
        streak += 1
    print("user 5 streak    :", streak, "days")


def feeds():
    """Push for most, pull for the famous"""
    r.sadd("followers:asha", "ravi", "meena")
    r.sadd("famous:followed_by:ravi", "chef_star")       # has millions of followers

    def post(author, post_id, famous=False):
        r.zadd(f"posts:{author}", {post_id: post_id})
        if not famous:
            for fan in r.smembers(f"followers:{author}"):
                r.zadd(f"feed:{fan}", {post_id: post_id})
                r.zremrangebyrank(f"feed:{fan}", 0, -501)     # keep the newest 500

    post("asha", 101)
    post("chef_star", 102, famous=True)
    post("asha", 103)

    def read(user):
        sources = [f"feed:{user}"] + [f"posts:{a}" for a in r.smembers(f"famous:followed_by:{user}")]
        return r.zunion(sources, aggregate="MAX")[::-1][:20]

    print("stored in ravi's feed :", r.zrange("feed:ravi", 0, -1, desc=True))
    print("what ravi sees        :", read("ravi"))
    print("what meena sees       :", read("meena"))


EXPERIMENTS = [leaderboard, ties, missed_message, store_then_notify,
               consumer_groups, riders_nearby, activity, feeds]


if __name__ == "__main__":
    pick = int(sys.argv[1]) if len(sys.argv) > 1 else None
    for number, experiment in enumerate(EXPERIMENTS, start=1):
        if pick in (None, number):
            print(f"\n=== {number}. {experiment.__doc__.strip().splitlines()[0]}")
            r.flushdb()
            experiment()
