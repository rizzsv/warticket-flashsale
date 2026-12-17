"""Samples the API's goroutines every 3 s via pprof and counts what they wait on (W5-05).

usage: goroutines.py <out.jsonl>; runs until killed or the API's pprof (127.0.0.1:16060) stops answering.
redis_pool_wait: waiting for a go-redis connection; pg_pool_wait: waiting for a pgx connection."""
import re,sys,urllib.request,time,json
out=open(sys.argv[1],'w'); t0=time.time()
while True:
    try:
        t=urllib.request.urlopen('http://127.0.0.1:16060/debug/pprof/goroutine?debug=1',timeout=5).read().decode()
    except Exception:
        break
    c={'redis_pool_wait':0,'pg_pool_wait':0,'pg_query':0,'redis_io':0,'total':0}
    for b in t.split('\n\n'):
        m=re.match(r'(\d+) @',b.strip())
        if not m: continue
        n=int(m.group(1)); c['total']+=n
        if 'waitTurn' in b: c['redis_pool_wait']+=n
        elif 'puddle' in b or 'pgxpool.(*Pool).Acquire' in b: c['pg_pool_wait']+=n
        elif 'pgconn' in b: c['pg_query']+=n
        elif 'go-redis' in b: c['redis_io']+=n
    c['t']=round(time.time()-t0,1); out.write(json.dumps(c)+'\n'); out.flush()
    time.sleep(3)
