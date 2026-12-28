"""Make a small referential slice for bounded concurrent runs."""
import os,sys,subprocess
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from run import TP, CB, sql_queries
out=Path(sys.argv[1]).resolve()
out.mkdir(exist_ok=True)
sql=["SET threads=5"]
for path in sorted((TP/'parquet').glob("*.parquet")):
    sql.append(f"create view {path.stem} as from '{path}'")
sql.append(f"create view hits as from '{CB}/parquet/hits_0.parquet'")
for name,condition in dict(orders='o_orderkey<60000',lineitem='l_orderkey<60000',
    customer='c_custkey in (select o_custkey from orders where o_orderkey<60000)',
    part='p_partkey in (select l_partkey from lineitem where l_orderkey<60000)',
    partsupp='(ps_partkey,ps_suppkey) in (select l_partkey,l_suppkey from lineitem where l_orderkey<60000)',
    supplier='true',nation='true',region='true',hits="hash(WatchID)%32=0 or URL like '%google%'").items():
    sql.append(f"copy (from {name} where {condition}) to '{out}/{name}.parquet' (compression zstd,row_group_size 8192)")
subprocess.run([os.environ['DUCKDB_BIN'],'-bail'],input=';\n'.join(sql)+';',text=True,check=True)
for p in out.glob('*.parquet'):
    subprocess.run([sys.argv[2],'copy','5','1',str(p.with_suffix(''))],check=True)
queries=sql_queries()
(out/'queries').write_text(''.join('-- '+q+'\n'+queries[q]+';\n' for q in 'T1 T3 T6 T9 T20 C6 C21 C23 C42'.split()))
