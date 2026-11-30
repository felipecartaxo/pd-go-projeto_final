import argparse,csv,json,statistics
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument('campanha',type=Path);a=p.parse_args();base=a.campanha
runs=[];pubs=[];recovery=[];broker=[]
for f in sorted(base.glob('*/result.json')):
 r=json.loads(f.read_text()); name=r['run_id']; runs.append({k:v for k,v in r.items() if isinstance(v,(str,int,float))})
 for x in r.get('publisher_details') or []: pubs.append(dict(run_id=name,**{k:v for k,v in x.items() if k!='latency'},**{'latency_'+k:v for k,v in x['latency'].items()}))
 for x in r.get('failover') or []: recovery.append(dict(run_id=name,**x))
 for log in f.parent.glob('B*.err.log'):
  for line in log.read_text(errors='replace').splitlines():
   if 'broker throughput interval' in line: broker.append(dict(run_id=name,log=log.name,line=line))
def save(name,rows):
 if not rows:return
 keys=list(dict.fromkeys(k for row in rows for k in row));
 with (base/name).open('w',newline='',encoding='utf-8-sig') as f:
  w=csv.DictWriter(f,keys);w.writeheader();w.writerows(rows)
if not runs:raise SystemExit('Nenhum resultado encontrado')
for name,rows in [('resumo.csv',runs),('publicadores.csv',pubs),('recuperacao.csv',recovery),('intervalos-broker.csv',broker)]:save(name,rows)
import matplotlib.pyplot as plt
out=base/'graficos';out.mkdir(exist_ok=True)
def chart(name,labels,values,y):
 if not labels:return
 plt.figure(figsize=(max(7,min(16,len(labels)*.6)),5));plt.bar(labels,values);plt.ylabel(y);plt.xticks(rotation=45,ha='right');plt.tight_layout();plt.savefig(out/(name+'.png'),dpi=160);plt.close()
for placement in ('1','2','mixed'):
 groups={}
 for r in runs:
  if r['run_id'].startswith('W01') and r['subscriber_broker']==placement:groups.setdefault((r['subscribers'],r['rate']),[]).append(r)
 for metric in ('delivery_throughput_msg_s','latency_p95_ms','delivery_rate_pct'):
  keys=sorted(groups);chart('W01-'+placement+'-'+metric,[f'{s}/{r}' for s,r in keys],[statistics.mean(x[metric] for x in groups[k]) for k in keys],metric+' (media das execucoes)')
for metric in ('latency_p95_ms','throughput_msg_s','delivery_rate_pct'):
 for workload in ('W02','W03'):
  groups={}
  for x in pubs:
   if x['run_id'].startswith(workload):
    label=('baseline' if 'baseline' in x['run_id'] else 'com agressor')+' '+x['role'];groups.setdefault(label,[]).append(x[metric])
  chart(workload+'-'+metric,list(groups),[statistics.mean(v) for v in groups.values()],metric)
chart('W04-recuperacao',[x['run_id']+' '+x['client'] for x in recovery if x['recovery_after_fault_ms'] is not None],[x['recovery_after_fault_ms'] for x in recovery if x['recovery_after_fault_ms'] is not None],'Recuperacao observada (ms)')
print('Resultados:',base)
