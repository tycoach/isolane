#!/usr/bin/env bash
# Prometheus tenant-label experiment using isolane's committed scrape configs.
# Needs: prometheus binary, python3 with prometheus_client. Usage: ISOLANE_REPO=/path ./prom_labels.sh
set -uo pipefail
: "${ISOLANE_REPO:?set ISOLANE_REPO}"
W=$(mktemp -d); cd "$W"
python3 -I - <<E
import re
out=["global: {scrape_interval: 2s}","scrape_configs:"]
for n in ("brand_a","brand_b","brand_c"):
    t=open("$ISOLANE_REPO/monitoring/prometheus/scrape_configs/%s.yml"%n).read()
    for b in re.split(r"\n(?=  - job_name)",t.strip()):
        if "go-worker" in b: out.append(b.replace("go-worker:9090","localhost:9778").replace("30s","2s"))
open("prom.yml","w").write("\n".join(out)+"\n")
E
python3 - <<'E' & EP=$!
from prometheus_client import Counter,start_http_server
import time
c=Counter("ude_batch_records_processed_total","x",["pipeline"]); start_http_server(9778)
c.labels("orders").inc(5000)   # 5000 records, processed for ONE tenant; the worker emits no tenant label
time.sleep(40)
E
prometheus --config.file=prom.yml --storage.tsdb.path="$W/data" --web.listen-address=:9099 >prom.log 2>&1 & PP=$!
sleep 10
echo "per tenant label (true total is 5000):"
curl -s 'localhost:9099/api/v1/query?query=ude_batch_records_processed_total' | python3 -I -c 'import sys,json;[print(" ",x["metric"]["tenant"],x["value"][1]) for x in json.load(sys.stdin)["data"]["result"]]'
echo "sum:"; curl -s 'localhost:9099/api/v1/query?query=sum(ude_batch_records_processed_total)' | python3 -I -c 'import sys,json;print(" ",json.load(sys.stdin)["data"]["result"][0]["value"][1])'
echo "with &tenant=brand_a (the Grafana datasource setting):"
curl -s 'localhost:9099/api/v1/query?query=ude_batch_records_processed_total&tenant=brand_a' | python3 -I -c 'import sys,json;print(" ",sorted(x["metric"]["tenant"] for x in json.load(sys.stdin)["data"]["result"]))'
kill $PP $EP 2>/dev/null; rm -rf "$W"
