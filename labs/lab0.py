"""
Redis course, Lesson 0: Start here
Shivank Agrawal - Future with Shivank

HOW TO RUN (optional, you can also just read)
  1. Start a practice Redis (this lab deletes everything in it):
         docker run --rm -p 6399:6379 redis:8.10
  2. pip install redis
  3. python lab0.py        -> runs every experiment
     python lab0.py 2      -> runs only experiment 2
"""
import sys
import time

import redis

r = redis.Redis(host="localhost", port=6399, decode_responses=True)


def first_commands():
    """Save, read, count and delete"""
    r.set("name", "Asha")               # save
    print(r.get("name"))                # read

    r.set("plates", 5)
    r.decr("plates")                    # one plate sold
    print(r.get("plates"))

    r.delete("name")
    print(r.get("name"))                # nothing there any more


def timer():
    """A value that disappears by itself"""
    r.set("otp", "4321", ex=2)          # live for 2 seconds
    print("now        :", r.get("otp"))
    time.sleep(2.1)                     # wait a little longer than that
    print("2 s later  :", r.get("otp"))


def shapes():
    """The same idea, five shapes"""
    r.set("menu:7", "Paneer Roll")                          # string: one value
    r.rpush("queue", "order1", "order2")                    # list: a line
    r.hset("rider:42", mapping={"name": "Ravi", "city": "Pune"})   # hash: a form
    r.sadd("guests", "asha", "ravi", "asha")                # set: no repeats
    r.zadd("points", {"ravi": 48, "meena": 52})             # sorted set: a scoreboard

    print("string    :", r.get("menu:7"))
    print("list      :", r.lrange("queue", 0, -1))
    print("hash      :", r.hgetall("rider:42"))
    print("set       :", r.scard("guests"), "different guests")
    print("sorted set:", r.zrange("points", 0, -1, desc=True))


SELL = """
local left = tonumber(redis.call('GET', KEYS[1]))
if left > 0 then
  redis.call('DECR', KEYS[1])
  return 'sold'
end
return 'sorry'
"""


def first_script():
    """Our first small recipe in Lua"""
    r.set("plates", 2)
    sell = r.register_script(SELL)      # give Redis the recipe
    for customer in ("Asha", "Ravi", "Meena"):
        print(customer, "->", sell(keys=["plates"]))
    print("plates left:", r.get("plates"))


EXPERIMENTS = [first_commands, timer, shapes, first_script]


if __name__ == "__main__":
    pick = int(sys.argv[1]) if len(sys.argv) > 1 else None
    for number, experiment in enumerate(EXPERIMENTS, start=1):
        if pick in (None, number):
            print(f"\n=== {number}. {experiment.__doc__.strip().splitlines()[0]}")
            r.flushdb()
            experiment()
