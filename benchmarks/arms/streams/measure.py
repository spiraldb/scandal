"""Run once per host/reader/format/stream count. The server only serves the fixture."""
from pathlib import Path
import signal, asyncio, collections, hashlib, json, os, re, sys, time

root=Path(sys.argv[1]).resolve()
bin_dir=Path(sys.argv[2]).resolve()
files={p.name:p.read_bytes() for p in root.glob('*.*') if p.suffix in ('.vortex','.parquet')}
class Link:
    def __init__(self):
        self.until=collections.defaultdict(float)
        self.live=self.peak=self.calls=self.size=0
    async def serve(self,reader,writer):
        try:
            while data:=await reader.readline():
                if not data.strip(): continue
                method,path,_=data.decode().split()
                headers={}
                while (line:=await reader.readline()).strip():
                    k,v=line.decode().split(':',1)
                    headers[k.lower()]=v.strip()
                _,stream,name=path.split('/',2)
                if name not in files:
                    writer.write(b'HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n')
                    continue
                blob=files[name]
                start,end=0,len(blob)
                code='200 OK'
                extra=''
                if 'range' in headers:
                    a,b=headers['range'].split('=')[1].split('-')
                    start=int(a) if a else max(0,len(blob)-int(b))
                    if a and b:end=min(end,int(b)+1)
                    code='206 Partial Content'
                    extra=f'Content-Range: bytes {start}-{end-1}/{len(blob)}\r\n'
                body=blob[start:end] if method!='HEAD' else b''
                self.calls+=1
                self.size+=len(body)
                self.live+=1
                self.peak=max(self.peak,self.live)
                try:
                    await asyncio.sleep(.03)
                    now=time.monotonic()
                    self.until[stream]=max(now,self.until[stream])+len(body)/(100*1024**2)
                    await asyncio.sleep(self.until[stream]-now)
                    writer.write((f'HTTP/1.1 {code}\r\nAccept-Ranges: bytes\r\nContent-Length: {end-start}\r\n'
                        f'ETag: "{name}"\r\nLast-Modified: Mon, 01 Jan 2024 00:00:00 GMT\r\n{extra}\r\n').encode()+body)
                    await writer.drain()
                finally:self.live-=1
        except ConnectionError:pass
        finally:writer.close()

async def run(host,fmt,far,arm,n):
    link=Link()
    server=await asyncio.start_server(link.serve,'127.0.0.1',0)
    url='http://127.0.0.1:'+str(server.sockets[0].getsockname()[1])
    env=dict(os.environ,ALLOW_HTTP='true',TOKIO_WORKER_THREADS='8',RAYON_NUM_THREADS='8')
    if host=='df':
        env['STREAMS']=str(n)
        if far:env['DELAY_ROOT']=str(root)
        paths=[p.stem+'='+('test://tables/'+p.name if far else str(p)) for p in root.glob('*.'+fmt) if p.stem!='region']
        cmd=[bin_dir/'compare','queries',*paths,'--engines',{'native':'df' if fmt=='parquet' else 'v2','current':'old','next':'cursor'}[arm]]
    else:
        reader={'native':'read','current':'scandal','next':'next'}[arm]
        cmd=[bin_dir/'duckdb_native_suites','streams',reader,fmt,url if far else root,str(n)]
    proc=await asyncio.create_subprocess_exec('/usr/bin/time','-f','%M','-o','rss','taskset','-c','0-7',*cmd,cwd=root,env=env,stdout=-1,start_new_session=True)
    elapsed=cpu=hits=0
    results=[]
    try:
        async with asyncio.timeout(40):
            async for raw in proc.stdout:
                line=raw.decode().strip().split(',')
                if line[0]=='begin':
                    start=time.monotonic()
                    link.peak=link.size=link.calls=0
                    cpu,hits=map(int,line[1:])
                elif line[0]=='end':
                    elapsed=time.monotonic()-start
                    cpu=int(line[1])-cpu
                    hits=int(line[2])-hits
                    if host=='df': link.peak,link.calls,link.size=map(int,line[3:])
                elif line[0]=='query':
                    _,i,q,us,rows=line
                    results.append([i,q,int(us),int(rows)])
            await proc.wait()
    finally:
        server.close()
        if proc.returncode is None:
            os.killpg(proc.pid,signal.SIGKILL)
            await proc.wait()
    assert elapsed and not proc.returncode and len(results)==n*9,(cmd,proc.returncode,results[-1:])
    for r in results:
        r.append(hashlib.sha256((root/f'{r[0]}-{r[1]}.out').read_bytes()).hexdigest())
    return dict(host=host,fmt=fmt,far=far,arm=arm,n=n,seconds=elapsed,cpu=cpu,hits=hits,
        peak=link.peak,calls=link.calls,size=link.size,rss=int((root/'rss').read_text()),results=results)

async def main():
    for host in ('duck','df'):
        for fmt in ('parquet','vortex'):
            for far in (0,1):
                for arm in ('native','current','next'):
                    for n in (1,4,16):
                        tag=f'{host}-{fmt}-{far}-{arm}-{n}'
                        if len(sys.argv)>3 and not re.fullmatch(sys.argv[3],tag):continue
                        print(tag,file=sys.stderr,flush=True)
                        print(json.dumps(await run(host,fmt,far,arm,n)),flush=True)
asyncio.run(main())
