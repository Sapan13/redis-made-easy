"""
Redis course, Lesson 4: Sessions, limits, locks and queues
Shivank Agrawal - Future with Shivank

HOW TO RUN
  1. Start a practice Redis (this lab deletes everything in it):
         docker run --rm -p 6399:6379 redis:8.10
  2. pip install redis
  3. python lab4.py        -> runs every experiment
     python lab4.py 3      -> runs only experiment 3
"""
import json
import secrets
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import redis

r = redis.Redis(host="localhost", port=6399, decode_responses=True)


def sessions():
    """Log in, stay active, log out everywhere"""
    def login(user):
        sid = secrets.token_urlsafe(32)              # long and impossible to guess
        with r.pipeline() as p:                      # all steps together
            p.hset(f"sess:{sid}", mapping={"user": user, "started": int(time.time())})
            p.expire(f"sess:{sid}", 1800)            # 30 minutes without activity
            p.sadd(f"user:{user}:sessions", sid)
            p.execute()
        return sid

    def who_is(sid):
        data = r.hgetall(f"sess:{sid}")
        if not data:
            return None
        if time.time() - int(data["started"]) > 7 * 86400:   # 7 days, no matter what
            r.delete(f"sess:{sid}")
            return None
        r.expire(f"sess:{sid}", 1800)                # active, so restart the 30 minutes
        return data["user"]

    phone, laptop = login("asha"), login("asha")
    print("phone session :", phone[:12] + "...", "->", who_is(phone))
    for sid in r.smembers("user:asha:sessions"):     # "log out of all devices"
        r.unlink(f"sess:{sid}")
    r.delete("user:asha:sessions")
    print("after log out :", who_is(phone), who_is(laptop))


def fixed_window():
    """The hole at the edge of a minute"""
    def allowed(user, now, limit=5):
        key = f"rate:{user}:{int(now // 60)}"        # a new counter every minute
        count = r.incr(key)
        if count == 1:
            r.expire(key, 120)
        return count <= limit

    late = sum(allowed("ravi", 59) for _ in range(5))
    early = sum(allowed("ravi", 61) for _ in range(5))
    print(f"at 0:59 -> {late} allowed, at 1:01 -> {early} allowed")
    print("limit is 5 per minute, but", late + early, "passed in 2 seconds")


SLIDING_LOG = """
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1] - ARGV[2])
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) then return 0 end
redis.call('ZADD', KEYS[1], ARGV[1], ARGV[4])
redis.call('EXPIRE', KEYS[1], ARGV[2])
return 1
"""


SLIDING_COUNTER = """
local now, window, limit = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local old = tonumber(redis.call('GET', KEYS[2]) or 0)
local new = tonumber(redis.call('GET', KEYS[1]) or 0)
local still_counts = 1 - (now % window) / window
if old * still_counts + new + 1 > limit then return 0 end
redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], window * 2)
return 1
"""


TOKEN_BUCKET = """
local size, per_second, cost = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local t = redis.call('TIME')
local now = t[1] + t[2] / 1000000
local saved = redis.call('HMGET', KEYS[1], 'tokens', 'at')
local tokens = tonumber(saved[1]) or size
local at = tonumber(saved[2]) or now
tokens = math.min(size, tokens + (now - at) * per_second)
local ok = 0
if tokens >= cost then tokens = tokens - cost; ok = 1 end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'at', now)
redis.call('EXPIRE', KEYS[1], math.ceil(size / per_second) * 2)
return ok
"""


def better_limiters():
    """Closing the hole, three ways"""
    log = r.register_script(SLIDING_LOG)
    ok = [log(keys=["log:ravi"], args=[t, 60, 5, f"req{i}"])
          for i, t in enumerate([59] * 5 + [61] * 5)]
    print("sliding log     :", ok)

    counter = r.register_script(SLIDING_COUNTER)
    ok = [counter(keys=[f"cnt:ravi:{t // 60}", f"cnt:ravi:{t // 60 - 1}"], args=[t, 60, 5])
          for t in [59] * 5 + [61] * 5]
    print("sliding counter :", ok)

    bucket = r.register_script(TOKEN_BUCKET)
    ok = [bucket(keys=["bucket:ravi"], args=[5, 10, 1]) for _ in range(8)]
    print("token bucket    :", ok, "<- burst of 5")
    time.sleep(0.25)
    ok = [bucket(keys=["bucket:ravi"], args=[5, 10, 1]) for _ in range(4)]
    print("0.25 s later    :", ok, "<- 10 new tokens a second")


def locks():
    """Whose lock is it anyway?"""
    release = r.register_script("""
        if redis.call('GET', KEYS[1]) == ARGV[1] then
          return redis.call('DEL', KEYS[1])
        end
        return 0""")
    r.set("lock:order:77", "token-A", nx=True, px=50)
    print("A gets the lock for 50 ms, then freezes")
    time.sleep(0.08)
    print("B gets it       :", r.set("lock:order:77", "token-B", nx=True, px=5000))
    print("A wakes, releases with its token:", release(keys=["lock:order:77"], args=["token-A"]))
    print("B still holds it:", r.get("lock:order:77"))
    r.delete("lock:order:77")                      # what plain DEL would have done
    print("after plain DEL :", r.get("lock:order:77"), "<- anyone can enter now")


def fencing():
    """A numbered ticket stops the sleepy worker"""
    file = {"text": "", "last_ticket": 0}

    def write(ticket, text):
        if ticket < file["last_ticket"]:
            return "REJECTED (old ticket)"
        file.update(text=text, last_ticket=ticket)
        return "saved"

    a = r.incr("fence:file")                       # A gets the lock and ticket 1
    b = r.incr("fence:file")                       # A froze; B gets ticket 2
    print(f"B writes with ticket {b}:", write(b, "B's work"))
    print(f"A wakes up, ticket {a}  :", write(a, "A's old work"))


def reliable_queue():
    """A cook crashes. Another one finishes the order."""
    r.rpush("q:new", *[json.dumps({"id": i, "tries": 0}) for i in (77, 78)])
    take = r.register_script("""
        local job = redis.call('LMOVE', KEYS[1], KEYS[2], 'LEFT', 'RIGHT')
        if job then redis.call('ZADD', KEYS[3], ARGV[1], job) end
        return job""")
    put_back = r.register_script("""
        local late = redis.call('ZRANGE', KEYS[3], '-inf', ARGV[1], 'BYSCORE')
        for _, raw in ipairs(late) do
          redis.call('LREM', KEYS[2], 1, raw)
          redis.call('ZREM', KEYS[3], raw)
          local job = cjson.decode(raw)
          job.tries = job.tries + 1
          local where = KEYS[1]
          if job.tries >= 3 then where = KEYS[4] end
          redis.call('RPUSH', where, cjson.encode(job))
        end
        return #late""")
    keys = ["q:new", "q:doing", "q:deadline", "q:dead"]

    job = take(keys=keys, args=[time.time() + 0.1])   # must finish in 0.1 s
    print("Ravi takes      :", job, "and crashes")
    time.sleep(0.15)
    print("late jobs found :", put_back(keys=keys, args=[time.time()]))
    while job := take(keys=keys, args=[time.time() + 30]):
        with r.pipeline() as p:                       # finished: remove both records
            p.lrem("q:doing", 1, job)
            p.zrem("q:deadline", job)
            p.execute()
        print("Meena finishes  :", job)
    print("left in progress:", r.llen("q:doing"))


def delayed_jobs():
    """Do this later"""
    now = 1000
    r.zadd("later", {"remind:asha": now + 30, "coupon:ravi": now + 5, "report": now + 3600})
    claim = r.register_script("""
        local due = redis.call('ZRANGE', KEYS[1], '-inf', ARGV[1], 'BYSCORE', 'LIMIT', 0, 10)
        for _, job in ipairs(due) do
          redis.call('ZREM', KEYS[1], job)
          redis.call('RPUSH', KEYS[2], job)
        end
        return due""")
    for t in (now, now + 10, now + 40):
        print(f"clock {t}: due ->", claim(keys=["later", "q:new"], args=[t]))
    print("still waiting:", r.zrange("later", 0, -1))


def pay_once():
    """Five taps on Pay, one charge"""
    charges = []

    def pay(tap):
        body = "order 77, 450 rupees"
        claim = json.dumps({"state": "working", "body": body})
        if r.set("idem:pay-77", claim, nx=True, ex=86400):
            time.sleep(0.05)                          # talk to the bank
            charges.append(450)
            r.set("idem:pay-77", json.dumps({"state": "done", "body": body, "receipt": "R-901"}),
                  ex=86400)
            return "charged, receipt R-901"
        saved = json.loads(r.get("idem:pay-77"))
        if saved["body"] != body:
            return "error: same key, different request"
        return saved.get("receipt") or "please wait, already working"

    with ThreadPoolExecutor(5) as pool:
        for answer in sorted(pool.map(pay, range(5))):
            print(" tap ->", answer)
    print(" tap later ->", pay(6))
    print("bank charged", len(charges), "time")


EXPERIMENTS = [sessions, fixed_window, better_limiters, locks, fencing,
               reliable_queue, delayed_jobs, pay_once]


if __name__ == "__main__":
    pick = int(sys.argv[1]) if len(sys.argv) > 1 else None
    for number, experiment in enumerate(EXPERIMENTS, start=1):
        if pick in (None, number):
            print(f"\n=== {number}. {experiment.__doc__.strip().splitlines()[0]}")
            r.flushdb()
            experiment()
