# Redis made easy

Shivank Agrawal - Future with Shivank

Open `index.html` in a browser and start with Lesson 0. No installation is needed to read the lessons or use the simulators.

## Run the labs (optional)

```
docker run --rm -p 6399:6379 redis:8.10     # practice Redis for labs 0-5, 7, 8, 9
pip install -r labs/requirements.txt
python labs/lab1.py                         # all experiments of lesson 1
python labs/lab1.py 3                       # only experiment 3
```

- The labs delete everything in the Redis on port 6399. Never point them at a real one.
- Lab 6 starts and crashes its own small servers. It needs `redis-server` on your machine
  (Mac: `brew install redis`).
- Lab 9, experiments 1 to 3, call OpenAI. Each learner uses their own key, set as `OPENAI_API_KEY`
  in the terminal. Never write a key inside these files.
- Lab 2 needs Redis 8 for the Bloom filter. Lab 9 needs Redis 8 for vector sets.
