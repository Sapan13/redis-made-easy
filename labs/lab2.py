"""
Redis course, Lesson 2: Data types in depth
Shivank Agrawal - Future with Shivank

HOW TO RUN
  1. Start a practice Redis (this lab deletes everything in it):
         docker run --rm -p 6399:6379 redis:8.10
  2. pip install redis
  3. python lab2.py        -> runs every experiment
     python lab2.py 3      -> runs only experiment 3
"""
import sys

import redis

r = redis.Redis(host="localhost", port=6399, decode_responses=True)


def strings():
    """One name, one value: text, numbers and conditions"""
    r.mset({"menu:7": "Paneer Roll", "menu:8": "Masala Dosa"})
    print("MGET            :", r.mget("menu:7", "menu:8", "menu:404"))
    print("INCRBY          :", r.incrby("wallet:asha", 500))
    print("DECRBY          :", r.decrby("wallet:asha", 120))
    print("SET NX (first)  :", r.set("coupon:asha", "used", nx=True, ex=60))
    print("SET NX (again)  :", r.set("coupon:asha", "used", nx=True, ex=60))
    print("GETDEL          :", r.getdel("menu:8"), "then", r.get("menu:8"))
    r.append("log:77", "placed;")
    r.append("log:77", "cooked;")
    print("APPEND, STRLEN  :", r.get("log:77"), r.strlen("log:77"))
    print("GETRANGE 0 5    :", r.getrange("log:77", 0, 5))


def hashes():
    """A form with boxes: change one box, leave the rest"""
    r.hset("rider:42", mapping={"name": "Ravi", "city": "Pune", "trips": 0})
    print("HGET    :", r.hget("rider:42", "city"))
    print("HMGET   :", r.hmget("rider:42", "name", "phone"))
    print("HINCRBY :", r.hincrby("rider:42", "trips", 1))
    print("HSETNX  :", r.hsetnx("rider:42", "city", "Goa"), "(city already filled)")
    print("HGETALL :", r.hgetall("rider:42"))
    r.hexpire("rider:42", 60, "city")
    print("HTTL    :", r.httl("rider:42", "city", "name"), "(-1 = no timer)")


def bucketing():
    """100,000 tiny facts: one key each, or 100 per hash?"""
    def cost(save):
        r.flushdb()
        before = r.info("memory")["used_memory"]
        pipe = r.pipeline(transaction=False)
        for dish in range(100_000):
            save(pipe, dish)
            if dish % 1000 == 999:
                pipe.execute()
        return (r.info("memory")["used_memory"] - before) / 100_000

    alone = cost(lambda p, d: p.set(f"price:{d}", 100 + d % 400))
    grouped = cost(lambda p, d: p.hset(f"price:{d // 100}", d % 100, 100 + d % 400))
    print(f"one key per dish    : {alone:.0f} bytes per dish")
    print(f"100 dishes per hash : {grouped:.0f} bytes per dish")
    print("price of dish 4217  :", r.hget("price:42", 17))


def lists():
    """A queue that survives a crashed cook"""
    r.rpush("q:new", "o1", "o2", "o3")
    print("simple pop      :", r.lpop("q:new"), "(if the cook crashes now, o1 is lost)")
    job = r.lmove("q:new", "q:cooking:ravi", "LEFT", "RIGHT")
    print("LMOVE           :", job, "| copy kept in", r.lrange("q:cooking:ravi", 0, -1))
    print("cook crashes... :", "o2 is still in q:cooking:ravi")
    r.lmove("q:cooking:ravi", "q:new", "LEFT", "LEFT")
    print("put it back     :", r.lrange("q:new", 0, -1))
    job = r.lmove("q:new", "q:cooking:meena", "LEFT", "RIGHT")
    r.lrem("q:cooking:meena", 1, job)
    print("Meena finishes  :", job, "| her list:", r.lrange("q:cooking:meena", 0, -1))
    for i in range(1, 8):
        r.lpush("recent:asha", f"dish{i}")
        r.ltrim("recent:asha", 0, 4)
    print("latest 5 only   :", r.lrange("recent:asha", 0, -1))


def sets():
    """Guest lists, and what they have in common"""
    r.sadd("ordered:biryani", "asha", "ravi", "meena", "john")
    r.sadd("ordered:kheer", "meena", "asha", "zoya")
    both = sorted(r.sinter("ordered:biryani", "ordered:kheer"))
    print("both dishes      :", both)
    print("biryani, no kheer:", sorted(r.sdiff("ordered:biryani", "ordered:kheer")))
    print("either           :", sorted(r.sunion("ordered:biryani", "ordered:kheer")))
    print("how many in both :", r.sintercard(2, ["ordered:biryani", "ordered:kheer"]))
    print("asha twice?      :", r.sadd("ordered:kheer", "asha"), "(0 = already there)")
    print("winners          :", len(r.srandmember("ordered:biryani", 2)), "random names")


def sorted_sets():
    """A scoreboard that sorts itself"""
    r.zadd("riders", {"ravi": 48, "meena": 52, "john": 31, "zoya": 48})
    print("top 3         :", r.zrange("riders", 0, 2, desc=True, withscores=True))
    print("ravi +5       :", r.zincrby("riders", 5, "ravi"))
    print("ravi's place  :", r.zrevrank("riders", "ravi") + 1)
    print("40 to 50 trips:", r.zrange("riders", 40, 50, byscore=True))
    r.zadd("riders", {"john": 20}, gt=True)
    print("GT keeps best :", r.zscore("riders", "john"))
    r.zadd("names", {n: 0 for n in ("pav bhaji", "paneer roll", "pasta", "poha")})
    print("typed 'pa'    :", r.zrange("names", "[pa", "[pa\xff", bylex=True))


def bits():
    """Counting active users: exact, exact but tiny, or roughly"""
    pipe = r.pipeline(transaction=False)
    for user in range(0, 200_000, 2):            # 100,000 active users
        pipe.sadd("active:set", user)
        pipe.setbit("active:bits", user, 1)
        pipe.pfadd("active:hll", user)
    pipe.execute()
    print(f"set         : {r.scard('active:set'):>7,} users, {r.memory_usage('active:set', samples=0) / 1000:>8,.1f} KB")
    print(f"bitmap      : {r.bitcount('active:bits'):>7,} users, {r.memory_usage('active:bits') / 1000:>8,.1f} KB")
    print(f"HyperLogLog : {r.pfcount('active:hll'):>7,} users, {r.memory_usage('active:hll') / 1000:>8,.1f} KB")


def bitfields():
    """Tiny counters, and what happens when they overflow"""
    for mode in ("WRAP", "SAT", "FAIL"):
        r.delete("level")
        r.bitfield("level").set("u8", "#0", 250).execute()
        reply = r.bitfield("level", default_overflow=mode).incrby("u8", "#0", 10).execute()
        print(f"{mode:<5}: 250 + 10 =", reply[0])


def streams():
    """A shared register with sign-off"""
    r.xgroup_create("orders", "kitchen", id="0", mkstream=True)
    for order in (77, 78, 79):
        r.xadd("orders", {"order": order})
    for cook in ("ravi", "meena"):
        for _, entries in r.xreadgroup("kitchen", cook, {"orders": ">"}, count=1):
            entry_id, data = entries[0]
            print(f"{cook} takes order {data['order']}")
            if cook == "ravi":
                print("ravi signs off:", r.xack("orders", "kitchen", entry_id))
    print("still pending :", r.xpending("orders", "kitchen")["pending"], "(meena's)")
    print("still stored  :", r.xlen("orders"), "entries (reading does not delete)")


def geo():
    """Who is near me?"""
    r.geoadd("shops", (77.5946, 12.9716, "roll-point", 77.6245, 12.9352, "dosa-hub",
                       77.6412, 12.9719, "thali-house"))
    near = r.geosearch("shops", longitude=77.62, latitude=12.94, radius=5,
                       unit="km", sort="ASC", withdist=True)
    print("within 5 km :", near)
    print("two shops   :", r.geodist("shops", "roll-point", "dosa-hub", "km"), "km apart")
    print("it is really a", r.type("shops"))


def bloom():
    """'Never seen' is always true. 'Seen' may be wrong."""
    r.execute_command("BF.RESERVE", "coupons", 0.01, 10_000)
    pipe = r.pipeline(transaction=False)
    for i in range(10_000):
        pipe.execute_command("BF.ADD", "coupons", f"REAL{i}")
    pipe.execute()
    for i in range(10_000):
        pipe.execute_command("BF.EXISTS", "coupons", f"REAL{i}")
    print("real codes found  :", sum(pipe.execute()), "of 10000")
    for i in range(10_000):
        pipe.execute_command("BF.EXISTS", "coupons", f"FAKE{i}")
    print("fake codes let in :", sum(pipe.execute()), "of 10000")
    print("memory            :", r.memory_usage("coupons") // 1000, "KB")


EXPERIMENTS = [strings, hashes, bucketing, lists, sets, sorted_sets,
               bits, bitfields, streams, geo, bloom]


if __name__ == "__main__":
    pick = int(sys.argv[1]) if len(sys.argv) > 1 else None
    for number, experiment in enumerate(EXPERIMENTS, start=1):
        if pick in (None, number):
            print(f"\n=== {number}. {experiment.__doc__.strip().splitlines()[0]}")
            r.flushdb()
            experiment()
