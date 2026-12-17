"""Polls the admin stats endpoint every second during a run and records what moves (W5-05, RIZ-36 AC1).

usage: dashboard_watch.py <out.jsonl> <seconds>; reads loadtest/data/run.json and admin.json."""
import json,sys,time,urllib.request
run=json.load(open('loadtest/data/run.json')); tok=json.load(open('loadtest/data/admin.json'))['token']
url=f"http://127.0.0.1:18082/v1/admin/events/{run['event_id']}/stats"
out=open(sys.argv[1],'w'); t0=time.time(); lat=[]
while time.time()-t0 < float(sys.argv[2]):
    req=urllib.request.Request(url,headers={'Authorization':'Bearer '+tok})
    s=time.perf_counter()
    try:
        r=urllib.request.urlopen(req,timeout=5); body=json.load(r); cache=r.headers.get('X-Cache')
    except Exception as e:
        out.write(json.dumps({'t':round(time.time()-t0,1),'error':str(e)})+'\n'); time.sleep(1); continue
    ms=(time.perf_counter()-s)*1000; lat.append(ms)
    out.write(json.dumps({'t':round(time.time()-t0,1),'ms':round(ms,1),'cache':cache,'stats':body})+'\n'); out.flush()
    time.sleep(1)
lat.sort()
print(f"stats requests {len(lat)}  p50 {lat[len(lat)//2]:.1f} ms  p95 {lat[int(len(lat)*.95)]:.1f} ms  max {lat[-1]:.1f} ms")
