"""
Redis course, Lesson 9: Redis for AI apps
Shivank Agrawal - Future with Shivank

HOW TO RUN
  1. Start a practice Redis (this lab deletes everything in it):
         docker run --rm -p 6399:6379 redis:8.10
  2. pip install redis openai numpy
  3. export OPENAI_API_KEY=...your key...
  4. python lab9.py        -> runs every experiment
     python lab9.py 1      -> runs only experiment 1
  Experiments 1, 2 and 3 call OpenAI. Experiments 4 and 5 use only Redis.
"""
import json
import sys
import time

import numpy as np
import redis
from openai import OpenAI

r = redis.Redis(host="localhost", port=6399, decode_responses=True)
ai = OpenAI()
CHAT_MODEL = "gpt-6.1-terra"
EMBED_MODEL = "text-embedding-3-small"


def embed(text):
    numbers = ai.embeddings.create(model=EMBED_MODEL, input=text).data[0].embedding
    return np.array(numbers, dtype=np.float32).tobytes()


def ask_ai(messages):
    return ai.responses.create(model=CHAT_MODEL, input=messages).output_text


# How alike two questions must be. Tune this with your own questions.
MIN_SCORE = 0.85


def answer(question, shop):
    """Look for a similar old question first, then ask the model."""
    vector = embed(question)
    found = r.execute_command("VSIM", "cache", "FP32", vector, "WITHSCORES", "COUNT", 1,
                              "FILTER", f'.shop == "{shop}"')
    if found:
        old_id, score = (list(found.items())[0] if isinstance(found, dict) else found[:2])
        saved = r.get(f"answer:{old_id}")              # may have expired
        if saved and float(score) >= MIN_SCORE:
            return "from cache", round(float(score), 3), saved
    text = ask_ai([{"role": "system", "content": "You help food delivery customers. One short sentence."},
                   {"role": "user", "content": question}])
    new_id = f"q{r.incr('cache:next')}"
    r.set(f"answer:{new_id}", text, ex=86400)          # the answer lives one day
    r.execute_command("VADD", "cache", "FP32", vector, new_id,
                      "SETATTR", json.dumps({"shop": shop, "question": question}))
    return "from the model", None, text


def semantic_cache():
    """Same meaning, different words"""
    for question, shop in (("How do I cancel my order?", "tiffingo"),
                           ("I want to cancel the order I placed", "tiffingo"),
                           ("How do I change my address?", "tiffingo"),
                           ("How do I cancel my order?", "other-shop")):
        start = time.perf_counter()
        source, score, text = answer(question, shop)
        ms = (time.perf_counter() - start) * 1000
        print(f"[{source}, score {score}, {ms:.0f} ms] {question}\n    {text}")


def dish_search():
    """Search by meaning, then filter by price"""
    dishes = {"Chicken Biryani": 280, "Veg Pulao": 160, "Cold Coffee": 120,
              "Lemon Rice": 90, "Gulab Jamun": 80}
    for name, price in dishes.items():
        r.execute_command("VADD", "dishes", "FP32", embed(name), name,
                          "SETATTR", json.dumps({"price": price}))
    wish = embed("a spiced rice dish")
    print("closest      :", r.execute_command("VSIM", "dishes", "FP32", wish, "WITHSCORES", "COUNT", 3))
    print("under 200    :", r.execute_command("VSIM", "dishes", "FP32", wish, "WITHSCORES",
                                              "COUNT", 3, "FILTER", ".price < 200"))


def chat_memory():
    """A chat that remembers, without sending everything"""
    def chat(session, text):
        key, notes = f"{{chat:{session}}}:messages", f"{{chat:{session}}}:summary"
        r.rpush(key, json.dumps({"role": "user", "content": text}))
        recent = [json.loads(m) for m in r.lrange(key, -6, -1)]          # last 6 messages
        system = "You are TiffinGo's helper. Be brief. Earlier in this chat: " + (r.get(notes) or "nothing")
        reply = ask_ai([{"role": "system", "content": system}] + recent)
        r.rpush(key, json.dumps({"role": "assistant", "content": reply}))
        if r.llen(key) > 10:                                             # too long: shorten
            old = r.lrange(key, 0, -7)
            r.set(notes, ask_ai([{"role": "user", "content":
                  "Summarise in 2 lines, keep names, diet and order numbers.\nOld summary: "
                  + (r.get(notes) or "none") + "\nMessages: " + "\n".join(old)}]))
            r.ltrim(key, len(old), -1)
        r.expire(key, 1800)
        r.expire(notes, 1800)
        return reply

    for text in ("Hi, I'm Asha and I'm vegetarian.", "Suggest one dinner under 200 rupees.",
                 "What is my name, and what do I not eat?"):
        print("Asha:", text, "\n  AI:", chat("s1", text))


RESERVE = """
local size, per_second, cost = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local t = redis.call('TIME')
local now = t[1] + t[2] / 1000000
local saved = redis.call('HMGET', KEYS[1], 'tokens', 'at')
local tokens = math.min(size, (tonumber(saved[1]) or size) + (now - (tonumber(saved[2]) or now)) * per_second)
local ok = 0
if cost <= tokens then tokens = tokens - cost; ok = 1 end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'at', now)
redis.call('EXPIRE', KEYS[1], math.ceil(size / per_second) * 2)
return {ok, math.floor(tokens)}
"""


def token_limit():
    """Block the biggest possible bill, then return the change"""
    reserve = r.register_script(RESERVE)
    size, per_second = 10_000, 10_000 / 60             # 10,000 tokens a minute

    def request(prompt_tokens, max_output, really_used):
        most = prompt_tokens + max_output
        ok, left = reserve(keys=["bucket:hotel-a"], args=[size, per_second, most])
        if not ok:
            return f"needs {most}: REFUSED, {left} left"
        change = most - (prompt_tokens + really_used)  # the model has answered
        r.hincrbyfloat("bucket:hotel-a", "tokens", change)
        return f"held {most}, used {prompt_tokens + really_used}, returned {change}, {left + change} left"

    print("call 1:", request(3000, 2000, 400))
    print("call 2:", request(4000, 2000, 1500))
    print("call 3:", request(500, 4000, 300))


def daily_budget():
    """Stop before the money is gone"""
    spend = r.register_script("""
        local used = tonumber(redis.call('GET', KEYS[1]) or 0)
        if used + ARGV[1] > tonumber(ARGV[2]) then return {0, used} end
        used = redis.call('INCRBY', KEYS[1], ARGV[1])
        redis.call('EXPIRE', KEYS[1], 172800)
        return {1, used}""")
    limit = 50_000                                      # in paise: 500 rupees a day
    for step in range(1, 8):
        ok, used = spend(keys=["spend:hotel-a:2026-12-24"], args=[9_000, limit])
        note = "warn the owner" if ok and used >= 0.8 * limit else ""
        print(f"agent step {step}: {'ok     ' if ok else 'STOPPED'} used {used / 100:.0f} of 500 rupees {note}")
        if not ok:
            break


EXPERIMENTS = [semantic_cache, dish_search, chat_memory, token_limit, daily_budget]


if __name__ == "__main__":
    pick = int(sys.argv[1]) if len(sys.argv) > 1 else None
    for number, experiment in enumerate(EXPERIMENTS, start=1):
        if pick in (None, number):
            print(f"\n=== {number}. {experiment.__doc__.strip().splitlines()[0]}")
            r.flushdb()
            experiment()
