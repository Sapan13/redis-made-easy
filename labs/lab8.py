"""
Redis course, Lesson 8: Complete designs
Shivank Agrawal - Future with Shivank

HOW TO RUN
  1. Start a practice Redis (this lab deletes everything in it):
         docker run --rm -p 6399:6379 redis:8.10
  2. pip install redis
  3. python lab8.py        -> runs every experiment
     python lab8.py 3      -> runs only experiment 3
"""
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import redis

r = redis.Redis(host="localhost", port=6399, decode_responses=True, max_connections=300)

RESERVE = """
local left = tonumber(redis.call('GET', KEYS[1]) or 0)
local mine = tonumber(redis.call('HGET', KEYS[2], ARGV[1]) or 0)
if mine >= tonumber(ARGV[3]) then return 'LIMIT' end
if left < 1 then return 'SOLD OUT' end
redis.call('DECR', KEYS[1])
redis.call('HINCRBY', KEYS[2], ARGV[1], 1)
redis.call('ZADD', KEYS[3], ARGV[4], ARGV[2] .. '|' .. ARGV[1])
return 'RESERVED'
"""


GIVE_BACK = """
local late = redis.call('ZRANGE', KEYS[3], '-inf', ARGV[1], 'BYSCORE', 'LIMIT', 0, 100)
for _, item in ipairs(late) do
  redis.call('ZREM', KEYS[3], item)
  redis.call('INCR', KEYS[1])
  redis.call('HINCRBY', KEYS[2], string.match(item, '|(.*)'), -1)
end
return #late
"""


def flash_sale():
    """100 phones, 2,000 people, at the same moment"""
    keys = ["{phone}:left", "{phone}:bought", "{phone}:deadline"]
    r.set("{phone}:left", 100)
    reserve, give_back = r.register_script(RESERVE), r.register_script(GIVE_BACK)

    def tap(i):
        return reserve(keys=keys, args=[f"user{i}", f"order{i}", 1, 1000 + 300])

    with ThreadPoolExecutor(100) as pool:
        answers = list(pool.map(tap, range(2000)))
    print("reserved:", answers.count("RESERVED"), "| sold out:", answers.count("SOLD OUT"),
          "| left:", r.get("{phone}:left"))
    winners = [i for i, a in enumerate(answers) if a == "RESERVED"]
    print("a winner taps again:", tap(winners[0]))
    paid = winners[:80]
    # zrem returns 1 only if the reservation is still alive. Then we may write the order.
    orders = sum(r.zrem("{phone}:deadline", f"order{i}|user{i}") for i in paid)
    print("orders written:", orders)
    print("80 paid, 20 did not. After 5 minutes given back:", give_back(keys=keys, args=[1301]))
    print("left:", r.get("{phone}:left"), "| run it again:", give_back(keys=keys, args=[1301]))


def short_links():
    """Turn a number into a short code"""
    letters = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

    def code(n):
        text = ""
        while n:
            n, rest = divmod(n, 62)
            text = letters[rest] + text
        return text or "0"

    r.set("link:next", 1_000_000_000)
    for url in ("https://tiffingo.example/diwali", "https://tiffingo.example/menu/7"):
        short = code(r.incr("link:next"))
        r.set(f"link:{short}", url, ex=86400)
        print(short, "->", r.get(f"link:{short}"))
    print("6 letters give", f"{62 ** 6:,}", "codes; 7 letters give", f"{62 ** 7:,}")


def match_rider():
    """Two orders want the same rider"""
    for name, lon, lat in (("ravi", 77.6210, 12.9410), ("meena", 77.6260, 12.9450)):
        r.geoadd("riders", (lon, lat, name))

    def assign(order):
        for rider in r.geosearch("riders", longitude=77.62, latitude=12.94, radius=3,
                                 unit="km", sort="ASC", count=5):
            if r.set(f"offer:{rider}", order, nx=True, ex=15):   # 15 s to accept
                return f"{order} -> offered to {rider}"
        return f"{order} -> search wider"

    with ThreadPoolExecutor(3) as pool:
        for line in sorted(pool.map(assign, ["order77", "order78", "order79"])):
            print(line)


def chat():
    """Online, offline, and in the right order"""
    def send(room, sender, text, message_id):
        if not r.set(f"sent:{message_id}", 1, nx=True, ex=86400):
            return "duplicate ignored"
        number = r.incr(f"{{{room}}}:number")                    # one order for everyone
        r.xadd(f"{{{room}}}:log", {"n": number, "from": sender, "text": text}, maxlen=10_000)
        for person in r.smembers(f"{{{room}}}:people"):
            if person != sender:
                if r.exists(f"online:{person}"):
                    r.publish(f"to:{person}", f"{room}:{number}")
                else:
                    r.rpush(f"push:{person}", number)
        return f"message {number} saved"

    r.sadd("{family}:people", "asha", "ravi", "zoya")
    r.set("online:ravi", "server-3", ex=60)
    print(send("family", "asha", "Dinner at 8?", "m1"))
    print(send("family", "asha", "Dinner at 8?", "m1"), "(phone retried)")
    print(send("family", "asha", "Bring dessert", "m2"))
    print("zoya is offline, phone alerts waiting:", r.llen("push:zoya"))
    print("zoya opens the app:", [d["n"] + ". " + d["text"] for _, d in r.xrange("{family}:log")])


def two_regions():
    """One limit, two data centres"""
    limit, share = 1000, 100
    r.set("global:left", limit)
    regions = {"mumbai": 0, "delhi": 0}
    allowed = trips = 0
    for i in range(1500):
        region = "mumbai" if i % 3 else "delhi"
        if regions[region] == 0:                      # local tokens finished: ask for more
            trips += 1
            left = r.decrby("global:left", share)
            regions[region] = share if left >= 0 else -1
        if regions[region] > 0:
            regions[region] -= 1
            allowed += 1
    print("asked 1500, allowed", allowed, "| trips to the shared counter:", trips, "instead of 1500")


EXPERIMENTS = [flash_sale, short_links, match_rider, chat, two_regions]


if __name__ == "__main__":
    pick = int(sys.argv[1]) if len(sys.argv) > 1 else None
    for number, experiment in enumerate(EXPERIMENTS, start=1):
        if pick in (None, number):
            print(f"\n=== {number}. {experiment.__doc__.strip().splitlines()[0]}")
            r.flushdb()
            experiment()
