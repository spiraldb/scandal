"""Report one row per run, checking ordered answers against the single native reader."""
import sys, json
from statistics import median
rows = {}
for path in sys.argv[1:]:
    for line in open(path):
        d=json.loads(line)
        rows[d['host'],d['fmt'],d['far'],d['arm'],d['n']]=d

def cpu(d):
    return d['cpu']/len(d['results'])/1000

for (host,fmt,far,arm,n),d in rows.items():
    solo=rows.get((host,fmt,far,arm,1), d)
    baseline=rows.get((host,fmt,0,'native',1))
    if baseline:
        expected={q:(r,h) for _,q,t,r,h in baseline['results']}
        wrong={q for _,q,t,r,h in d['results'] if (r,h)!=expected[q]}
        if wrong:print('MISMATCH',host,fmt,far,arm,n,wrong,file=sys.stderr)
    short=[us/1000 for _,q,us,_,_ in d['results'] if q in ('T6','C6')]
    print(host,fmt,far,arm,n,round(len(d['results'])/d['seconds'],1),
          round(cpu(d),2),round(cpu(d)/cpu(solo),2),
          round(median(short),1),round(max(short),1),round(d['rss']/1024),
          d['peak'],d['calls'],d['size'],d['hits'])
