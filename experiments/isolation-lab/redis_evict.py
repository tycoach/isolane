"""Redis eviction experiment: can one tenant's writes evict another tenant's stream?

Usage: start Redis with the same settings as docker-compose.yml, then run:
  redis-server --port 6391 --save "" --appendonly no --maxmemory 512mb --maxmemory-policy allkeys-lru
  python redis_evict.py idle      # tenant A idle
  python redis_evict.py active    # tenant A's stream is read every batch
Swap --maxmemory-policy noeviction to see the control (writes for EVERY tenant are rejected).
Assumptions: 1 KB payloads, one stream per tenant (isolane's layout), LRU sampling is probabilistic, so run a few times.
"""
import sys, time, redis

mode = sys.argv[1] if len(sys.argv) > 1 else "idle"
port = int(sys.argv[2]) if len(sys.argv) > 2 else 6391
r = redis.Redis(port=port, decode_responses=True)
r.flushall(); r.config_resetstat()
for ns in ("brand_a", "brand_b"):
    r.xgroup_create(f"{ns}.work-queue", f"{ns}-consumer-group", id="0", mkstream=True)
for _ in range(1000):
    r.xadd("brand_a.work-queue", {"v": "x" * 200})
time.sleep(2)  # let brand_a's key go cold
n = 0
while n < 2_000_000:
    p = r.pipeline(transaction=False)
    for _ in range(2000):
        p.xadd("brand_b.work-queue", {"v": "y" * 1000})
    p.execute(); n += 2000
    if mode == "active":
        try:
            r.xreadgroup("brand_a-consumer-group", "w1", {"brand_a.work-queue": ">"}, count=1)
        except redis.exceptions.ResponseError as e:  # NOGROUP: the stream and group were evicted mid-run
            print("brand_a's reader got:", str(e)[:40]); break
    if r.info("stats")["evicted_keys"] > 0:
        break
print(f"mode={mode} brand_b_writes={n} evicted_keys={r.info('stats')['evicted_keys']} "
      f"brand_a_exists={bool(r.exists('brand_a.work-queue'))} brand_b_exists={bool(r.exists('brand_b.work-queue'))}")

# Cross-tenant read: a consumer group is a name, not an access control.
r.flushall()
for ns in ("brand_a", "brand_b"):
    r.xgroup_create(f"{ns}.work-queue", f"{ns}-consumer-group", id="0", mkstream=True)
r.xadd("brand_a.work-queue", {"records_json": "tenant-a-secret"})
got = r.xreadgroup("brand_a-consumer-group", "brand_b_worker", {"brand_a.work-queue": ">"}, count=1)
print("a client acting for brand_b read:", got[0][1][0][1]["records_json"])
