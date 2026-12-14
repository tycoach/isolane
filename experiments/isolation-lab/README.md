# isolane isolation lab

Reproduces the experiments behind "My isolation tests passed with isolation switched off".
Pinned to isolane commit `dffd5ad`. Each script prints what it expects next to what it got.

| Script | Question | Needs |
|---|---|---|
| `pg_lab.sh` | Does tenant context or RLS stop a superuser or the API role? Which broken boundaries does the pg test suite miss? | running isolane Postgres, psql, Python deps |
| `redis_evict.py` | Can tenant B evict tenant A's stream? Is a consumer group an access control? | Redis 7 |
| `prom_labels.sh` | Do the committed scrape configs give each tenant its own metrics? | prometheus, prometheus_client |

## Assumptions (state these in the article)
- Defaults from the repo: superuser `mtpif`, shared tenant-role password `change_me_dev`, Redis `maxmemory 512mb` with `allkeys-lru`.
- Redis LRU is sampled, so eviction results vary; run several times.
- `pg_lab.sh` mutates grants and policies and resets them between mutations. Use a throwaway database.
- Not covered: Kafka, Grafana, dbt, the API, the Go worker.

## Run
```
docker compose up -d postgres
ISOLANE_REPO=~/isolane ./pg_lab.sh
redis-server --port 6391 --save "" --appendonly no --maxmemory 512mb --maxmemory-policy allkeys-lru &
python redis_evict.py idle; python redis_evict.py active
ISOLANE_REPO=~/isolane ./prom_labels.sh
```
