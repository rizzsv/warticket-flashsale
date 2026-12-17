"""Requests and slowest server-side duration per 2-second window: timeline.py <api.log> [windows] (W5-05).

Shows waves (e.g. polls that come back in lockstep) and which requests they slow down."""
import json,sys,datetime,collections
rows=[]
for l in open(sys.argv[1]):
    if '"http request"' not in l: continue
    j=json.loads(l); rows.append((datetime.datetime.fromisoformat(j['time']),j['path'],j['duration_ms']))
t0=min(r[0] for r in rows if r[1].endswith('/queue/join'))
b=collections.defaultdict(lambda: collections.defaultdict(list))
for t,p,d in rows:
    s=int((t-t0).total_seconds()//2)*2
    ep='reserve' if p=='/v1/reservations' else 'checkout' if p=='/v1/checkout' else 'status' if p.endswith('status') else 'webhook' if 'webhook' in p else 'join' if p.endswith('join') else None
    if ep: b[s][ep].append(d)
print("2-second windows from the first join: count and max server-side ms per endpoint")
for s in sorted(b)[:int(sys.argv[2]) if len(sys.argv)>2 else 16]:
    line=f"t={s:3d}s "
    for ep in ['join','status','reserve','checkout','webhook']:
        a=sorted(b[s][ep])
        if a: line+=f"{ep}:{len(a)} max{a[-1]} "
    print(line)
