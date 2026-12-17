"""Server-side latency per endpoint from the API access log: server_latency.py <api.log> (W5-05)."""
import json,sys,collections
d=collections.defaultdict(list)
for l in open(sys.argv[1]):
    if '"http request"' not in l: continue
    j=json.loads(l); p=j['path']
    ep='join' if p.endswith('/queue/join') else 'status' if p.endswith('/queue/status') else 'reserve' if p=='/v1/reservations' else 'checkout' if p=='/v1/checkout' else 'webhook' if 'webhook' in p else None
    if ep: d[ep].append(j['duration_ms'])
def pct(a,q):
    a=sorted(a); return a[min(len(a)-1,int(q*len(a)))]
print("server-side duration_ms from the API access log")
for ep in ['join','status','reserve','checkout','webhook']:
    a=d[ep]
    if a: print(f"{ep:9s} n={len(a):6d} p50={pct(a,.5)} p95={pct(a,.95)} p99={pct(a,.99)} max={max(a)}")
