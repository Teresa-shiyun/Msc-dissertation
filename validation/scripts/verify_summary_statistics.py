"""Reconstruct archived confidence intervals and check historical submission tables.

The table check requires docs/historical_dissertation.docx (not included).
"""
from pathlib import Path
import csv,json,random,re,zipfile,statistics as st,xml.etree.ElementTree as ET
import numpy as np
O=Path(__file__).resolve().parents[1]/'results/2026-11-16'
def read(n):
    with (O/n).open(encoding='utf-8-sig') as f:return list(csv.DictReader(f))
def write(n,rows):
    with (O/n).open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,rows[0].keys());w.writeheader();w.writerows(rows)
rows=read('paired_comparison_verification.csv')
for r in rows:
    d=json.loads(r['differences']); numeric=r['pair']=='P30_vs_F30'; x=[d[k] for k in (sorted(d,key=int) if numeric else d)]; r['reconstruction_order']='numeric' if numeric else 'archive lexicographic';g=random.Random(20260710)
    means=sorted(sum(g.choice(x) for _ in x)/len(x) for i in range(10000))
    lo,hi=means[250],means[9749];r.update(reconstructed_low=lo,reconstructed_high=hi)
    r['archived_endpoint_match']=max(abs(lo-float(r['saved_low'])),abs(hi-float(r['saved_high'])))<=.000050001 if r['saved_low'] else ''
write('paired_comparison_verification.csv',rows)
root=Path(__file__).resolve().parents[2];ns={'w':'http://schemas.openxmlformats.org/wordprocessingml/2006/main'}
with zipfile.ZipFile(root/'docs/historical_dissertation.docx') as z:t=ET.fromstring(z.read('word/document.xml'))
tables=[[[ ''.join(x.text or '' for x in c.findall('.//w:t',ns)) for c in row.findall('w:tc',ns)] for row in tb.findall('w:tr',ns)] for tb in t.findall('.//w:tbl',ns)]
paper=[];metrics={'Mean p95 latency (ms)':'lat95_mean_ms','p95 latency (ms)':'lat95_mean_ms','SLO violation rate':'slo_violation_rate','Replica-seconds':'replica_seconds','Maximum-replica duration ratio':'time_at_max_replicas_frac'}
def check(table,row,field,s,val):
    s=s.replace('−','-').replace('+','')
    digits=len(s.split('.')[1]) if '.' in s else 0
    paper.append(dict(table=table,row=row,field=field,published=s,recalculated=val,agreement=abs(float(s)-val)<=.5*10**-digits+1e-10))
def ci(table,key,s,r):
    for side,target in zip(['low','high'],re.findall(r'[−+-]?\d+(?:\.\d+)?',s)):
        check(table,key,'CI '+side,target,float(r['reconstructed_'+side]))
runs=read('run_level_verification.csv')
for arm,*cells in tables[4][1:]:
    def vals(k):return [float(r['saved']) for r in runs if r['arm']==arm and r['metric']==k]
    x=vals('lat95_mean_ms')
    for name,s,v in zip(tables[4][0][1:],cells,[st.mean(x),st.median(x),st.stdev(x),st.mean(vals('slo_violation_rate')),st.mean(vals('replica_seconds'))]):check('arm summary',arm,name,s,v)
for i,table in enumerate([5,6,8,9,10]):
    for line,c in enumerate(tables[table][1:]):
        scope='primary'
        if table==10:pair='G30_vs_P30';metric='lat95_mean_ms';scope=['primary','exclude_block6','exclude_block7','exclude_block6_and_block7'][line]
        elif table==9:pair=c[0].replace('−','_vs_');metric=metrics[c[1]]
        else:pair={5:'G30_vs_P30',6:'G30_vs_F30',8:'P30_vs_F30'}[table];metric=metrics[c[0]]
        r=next(y for y in rows if (y['scope'],y['pair'],y['metric'])==(scope,pair,metric));key=scope+' '+pair+' '+metric
        check(table,key,'mean',c[2 if table in [9,10] else 1],float(r['mean']));ci(table,key,c[3],r)
        if table!=10:
            check(table,key,'effect size',c[4],float(r['mean'])/float(r['sd']))
            l,h=re.findall(r'\d+',c[5]);check(table,key,'lower',l,float(r['lower']));check(table,key,'denominator' if table==9 else 'higher',h,float(r['n' if table==9 else 'higher']))
            if table!=9:check(table,key,'median',c[2],float(r['median']))
write('historical_document_comparison.csv',paper)
print('CI archive',sum(r['archived_endpoint_match'] is True for r in rows),sum(bool(r['saved_low']) for r in rows));print('paper',len(paper),[r for r in paper if not r['agreement']])


