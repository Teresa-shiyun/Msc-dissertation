"""Validate saved run metrics, replay records and paired comparisons."""
from pathlib import Path
import sys,csv,json,hashlib,math,statistics as st,collections,xml.etree.ElementTree as ET
from datetime import datetime,timezone
import numpy as np
V=Path(__file__).resolve().parents[1]
R=V.parent
O=V/'results/2026-11-16'
H=V/'results/2026-11-05'
sys.path.insert(0,str(V/'scripts'))
import offline_validate as v
def save(name,rows):
    with (O/name).open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
def cases(p):
    return {x.get('classname')+'::'+x.get('name'):('failed' if x.find('failure') is not None else 'error' if x.find('error') is not None else 'skipped' if x.find('skipped') is not None else 'passed') for x in ET.parse(p).iter('testcase')}
orig=cases(H/'unit_test_results.xml');after=cases(V/'isolated_repair/regression_test_results.xml');mapping={r['test_id']:r for r in v.read_csv(H/'test_failure_analysis.csv')}
assert set(orig)==set(after) and set(mapping)=={k for k in orig if orig[k]=='failed'}
save('../../isolated_repair/test_case_comparison.csv',[dict(test=k,group=mapping.get(k,{}).get('root_cause_id',''),baseline=orig[k],modified=after[k]) for k in orig])
S=R/'results/final_cumulative_analysis_10block'
stored={r['run_id']:r for r in v.read_csv(S/'run_level_results.csv')}
old=v.read_json(H/'offline_results.json')
q=[];runs=[];events=[];replay=[];points={};paired=[];pcounts=collections.Counter();pr=[];missing=collections.Counter()
def utc(t):return datetime.fromtimestamp(t,timezone.utc).isoformat()
digits={'lat95_mean_ms':3,'slo_violation_rate':4,'replica_seconds':2,'time_at_max_replicas_frac':4,'scale_changes':0}
for row in v.read_csv(v.MANIFEST):
    rid=row['run_id'];b=int(row['block']);arm=row['arm'];d=v.run_dir(b,rid);m=v.read_json(d/'meta.json')
    p=d/('metrics_recovered.csv' if row['metrics_source']=='recovered' else 'metrics.csv')
    raw=v.read_csv(p);g=collections.defaultdict(list)
    start,end=map(v.epoch,[m['t_start'],m['t_end']])
    for r in raw:g[r['metric'],r['labels']].append((float(r['ts']),float(r['value'])))
    for metric in v.REQUIRED:
        valid=any(k==metric and 'cloud' in label for k,label in g)
        assert valid,(rid,metric)
    for (k,label),series in g.items():
        ts=[t for t,x in series];gaps=np.diff(sorted(ts));bad=sum(not math.isfinite(t) or not math.isfinite(x) for t,x in series)
        q.append(dict(run=rid,metric=k,label=label,n=len(ts),nonfinite=bad,unsorted=sum(np.diff(ts)<0),duplicates=len(ts)-len(set(ts)),start_gap=min(ts)-start,end_gap=end-max(ts),max_gap=max(gaps,default=0),gaps_gt30=sum(gaps>30),outside=sum(not start<=t<=end for t in ts)))
    rep=g['replicas_status','deployment=workload-cloud'];calc=v.aggregates(g);calc['time_at_max_replicas_frac']=sum(x==6 for _,x in rep)/len(rep)
    for k,dec in digits.items():
        x=calc[k];saved=float(stored[rid][k]);points[b,arm,k]=round(x,dec)
        runs.append(dict(run=rid,block=b,arm=arm,metric=k,value=x,saved=saved,difference=x-saved,match=abs(x-saved)<=0.5*10**-dec+1e-12,n=len(g['lat95_ms','tier=cloud'] if k in ['lat95_mean_ms','slo_violation_rate'] else rep),source=str(p.relative_to(R)),sha256=v.sha256(p),original=m['validity'],accepted=row['inclusion_status'],start=m['t_start'],end=m['t_end']))
    if arm[0]=='H':continue
    log=d/'agent_historical_agent_events.jsonl';ee=[json.loads(s) for s in log.read_text().splitlines() if s.strip()]; rec=old['agent_logs'][rid]
    cd={};cdmiss=[];amb=[];unknown=[];fieldcounts=collections.Counter()
    for i,e in enumerate(ee,1):
        ts=v.epoch(e['ts']);act=e['engine_action'];inp=e['inputs'];miss=tuple(k for k,x in inp.items() if x is None);missing[miss]+=1
        if arm=='P30':
            a=e['predicted_replicas'];c=e['reactive_guard_replicas'];pcounts['equal' if a==c else 'lower' if a<c else 'higher']+=1;pr.append(e['current_total_rps'])
        if act in ['scale_up','scale_down']:
            if act in cd:
                last=cd[act];lim=30 if act=='scale_up' else 180;delta=ts-last
                if abs(delta-lim)<1:amb.append(i)
                elif (delta>=lim)!=e['cooldown_eligible']:cdmiss.append(i)
            else:unknown.append(i)
            if e['applied']:cd[act]=ts
        if e['applied'] and act=='scale_down' and 'lat95_5m_ms' in miss:
            target=e['to_replicas'];state={}
            for metric in ['replicas_spec','replicas_status']:
                obs=[(utc(t),x) for t,x in sorted(g[metric,'deployment=workload-cloud']) if t>ts]
                state[metric]={'next':obs[0] if obs else None,'first_target':next((z for z in obs if z[1]==target),None)}
            neigh={k:[(utc(t),x) for t,x in ser if abs(t-ts)<=300] for (k,label),ser in g.items() if label=='tier=cloud' or (label=='deployment=workload-cloud')}
            events.append(dict(run=rid,line=i,log=str(log.relative_to(R)),event=e,prior_logged_same_direction=[a['ts'] for a in ee[:i-1] if a['engine_action']==act and a['applied']],state=state,ready='not recorded in selected series or lifecycle fields',nearby=neigh,controller_window=[(j,a) for j,a in enumerate(ee,1) if abs(v.epoch(a['ts'])-ts)<=300]))
    replay.append(dict(run=rid,arm=arm,total=len(ee),eligible=rec['oracle_checked_events'],replayed=rec['oracle_checked_events'],excluded=rec['history_warmup_excluded'],reason='first five cycles lack pre-log history',mismatches=len(rec['decision_mismatches']),unconfirmed=len(rec['targets_unverifiable_due_to_window_end']),cooldown_disagreements=cdmiss,boundary_ambiguous=amb,first_direction_without_prior_logged_action=unknown,forecast_winners=rec['winning_candidates'].get('predict',0),log=str(log.relative_to(R))))
save('time_series_checks.csv',q);save('run_level_verification.csv',runs);save('decision_replay_results.csv',replay)
(O/'historical_agent_events.json').write_text(json.dumps(events,indent=2),encoding='utf8')
a=v.read_json(S/'analysis_results.json')
for scope,exc in [('primary',[]),('exclude_block6',[6]),('exclude_block7',[7]),('exclude_block6_and_block7',[6,7])]:
    blocks=sorted(set(range(1,11))-set(exc),key=str)
    section=a['primary_analysis'] if not exc else a['sensitivity_analysis'][scope]
    h=section['hpa_target_diagnostic_H50_H100_H115' if not exc else 'hpa_diagnostic'].get('pairwise_diffs',{})
    pred=section['predictor_comparison_G30_P30_F30' if not exc else 'predictor_comparison']['block_paired_differences']
    for pair in ['G30_vs_P30','G30_vs_F30','P30_vs_F30','H50_vs_H100','H100_vs_H115','H50_vs_H115']:
        l,r=pair.split('_vs_')
        for k in digits:
            vals=np.array([points[b,l,k]-points[b,r,k] for b in blocks]);boot=np.random.default_rng(20260710).choice(vals,(10000,len(vals))).mean(1);lo,hi=np.percentile(boot,[2.5,97.5],method='linear')
            ref=h.get(pair,{}).get(k) or pred.get(k,{}).get(pair,{})
            ci=ref.get('bootstrap_ci',{});mn=vals.mean();sl=ci.get('ci_low');sh=ci.get('ci_high')
            paired.append(dict(scope=scope,pair=pair,metric=k,n=len(vals),differences=json.dumps(dict(zip(blocks,vals.tolist()))),mean=mn,median=np.median(vals),sd=vals.std(ddof=1),lower=sum(vals<0),higher=sum(vals>0),tie=sum(vals==0),low=lo,high=hi,saved_mean=ref.get('mean_diff'),saved_low=sl,saved_high=sh,mean_matches=abs(mn-ref['mean_diff'])<=.000050001 if ref else None,CI='no archived comparator' if sl is None else 'same at 4 decimals' if max(abs(lo-sl),abs(hi-sh))<=.000050001 else 'same zero inclusion' if (lo<=0<=hi)==(sl<=0<=sh) else 'different zero inclusion'))
save('paired_comparison_verification.csv',paired)
print('run mismatches',[(r['run'],r['metric']) for r in runs if not r['match']]);print('CI',collections.Counter(r['CI'] for r in paired));print('P30',pcounts,min(pr),max(pr));print('events',[(e['line'],e['event']['ts'],e['event']['inputs'],e['event']['winning_candidate'],e['state']) for e in events]);print('missing',missing)
print('quality',len(q),{k:sum(r[k] for r in q) for k in ['outside','duplicates','unsorted','nonfinite','gaps_gt30']})



