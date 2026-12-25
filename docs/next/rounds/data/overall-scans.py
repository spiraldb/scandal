import subprocess,os,re,statistics as st
T={**os.environ,'MALLOC_MMAP_THRESHOLD_':'1000000000','MALLOC_TRIM_THRESHOLD_':'100000000000'}
W=[(1,4,7),(8,8,15),(16,16,15)]
tot={w:[] for w,_,_ in W}
print('case             reads o/n      MB o/n        | '+' | '.join(f'{w}w old/new ms' for w,_,_ in W),flush=True)
for l in open('/mnt/nvme/scandal-next-parquet/target/tools/list'):
    f,n=l.split(); c=n.removesuffix('.p'); out=[]; m={}
    for w,io,reps in W:
        o=subprocess.run(['/mnt/nvme/sn/bench/overall/scan',f,c,'--workers',str(w),'--io',str(io),'--reps',str(reps)],capture_output=True,text=True,env=T,cwd='/mnt/nvme/scandal-next-parquet')
        r={'old':[],'new':[]}; h=set()
        for x in re.finditer(r'^\S+\s+(old|new)\s+rows=(\d+) reads=(\d+) bytes=(\d+) ms=([\d.]+) hash=(\w+)',o.stdout,re.M):
            r[x[1]].append(float(x[5])); m.setdefault(x[1],(int(x[3]),int(x[4]))); h.add((x[2],x[6]))
        if not r['new'] or not r['old']: out.append('failed '+o.stderr[-200:]); continue
        a,b=(st.median(r[k][1:]) for k in ('old','new')); tot[w].append(b/a)
        out.append(f'{a:7.1f} {b:7.1f} {100*(b/a-1):+4.0f}%'+('' if len(h)==1 else ' ROWS DIFFER'))
    print(f"{n:16} {m['old'][0]:5}/{m['new'][0]:<5} {m['old'][1]/1e6:7.1f}/{m['new'][1]/1e6:<7.1f} | "+' | '.join(out),flush=True)
print('geometric mean new/old',{w:round(st.geometric_mean(v),3) for w,v in tot.items()})
