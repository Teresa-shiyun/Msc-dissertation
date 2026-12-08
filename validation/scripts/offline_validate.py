"""Recompute saved metrics and replay logged decisions without contacting services."""
from __future__ import annotations

import argparse
import collections
import csv
import hashlib
import json
import math
import re
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path
import xml.etree.ElementTree as ET
import zipfile

import yaml

ROOT=Path(__file__).resolve().parents[2]
BASE=ROOT/'results/core6_v1/raw_batch2_20260710'
MANIFEST=BASE/'incremental_blocks_6_10/accepted_runs.csv'
REQUIRED={'replicas_status','replicas_spec','cpu_cores','cpu_utilisation','mem_mib',
          'rps','lat50_ms','lat95_ms','lat99_ms','inflight'}
ARMS={'H50','H100','H115','G30','P30','F30'}


def read_csv(path):
    with path.open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))


def read_json(path):return json.loads(path.read_text(encoding='utf-8'))
def epoch(text):return datetime.fromisoformat(text.replace('Z','+00:00')).timestamp()
def sha256(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
    return h.hexdigest()


def integrate(points,method='trapezoid'):
    """Integrate using recorded sample timestamps."""
    x=sorted(points)
    if method=='left':return math.fsum((b[0]-a[0])*a[1] for a,b in zip(x,x[1:]))
    if method=='right':return math.fsum((b[0]-a[0])*b[1] for a,b in zip(x,x[1:]))
    return math.fsum((b[0]-a[0])*(a[1]+b[1])/2 for a,b in zip(x,x[1:]))


def aggregates(groups):
    lat=[v for t,v in groups['lat95_ms','tier=cloud']]
    rep=sorted(groups['replicas_status','deployment=workload-cloud'])
    return {'lat95_mean_ms':statistics.mean(lat),'slo_violation_rate':sum(v>200 for v in lat)/len(lat),
            'replica_seconds':integrate(rep),'scale_changes':sum(a[1]!=b[1] for a,b in zip(rep,rep[1:]))}


def run_dir(block,run_id):
    directory=BASE if block<=3 else BASE/('incremental_blocks_4_5' if block<=5 else 'incremental_blocks_6_10')
    return directory/run_id


def lifecycle(path):
    ticks=[json.loads(s) for s in path.read_text(encoding='utf-8').splitlines() if s.strip()]
    findings=[];roles={}
    for role in sorted({t['role'] for t in ticks}):
        part=sorted((t for t in ticks if t['role']==role),key=lambda t:t['ts'])
        initial={p['uid'] for p in part[0]['pods']};counts=collections.defaultdict(list)
        for tick in part:
            for p in tick['pods']:
                if p.get('restart_count') is not None:counts[p['uid']].append(p['restart_count'])
        for uid,values in counts.items():
            baseline=values[0] if uid in initial else 0
            if max(values)>baseline:findings.append({'role':role,'uid':uid,'baseline':baseline,'maximum':max(values)})
        roles[role]={'ticks':len(part),'distinct_uids':len(counts),'empty_observations':sum(not t['pods'] for t in part)}
    return {'roles':roles,'restart_violations':findings}


def reference_decision(event,history,model,enabled):
    """Compute a reference decision from saved policy equations."""
    inputs=event['inputs'];n=max(event['current_replicas'],1)
    def fallback(value,other):return other if value is None else float(value)
    cpu=fallback(inputs['cpu_60s'],fallback(inputs['cpu_30s'],0.))
    lat=fallback(inputs['lat95_30s_ms'],fallback(inputs['lat95_5m_ms'],0.))
    rpp=fallback(inputs['rps_per_pod'],0.);total=max(0.,rpp*n)
    history.append((total,cpu,lat));history[:]=history[-6:]
    delta=[0.,0.,0.] if len(history)<2 else [history[-1][i]-history[0 if len(history)>=4 else -2][i] for i in range(3)]
    features=dict(replicas=float(n),total_rps=total,rps_per_pod=rpp,cpu_60s=cpu,lat95_ms=lat,
                  d_total_rps=delta[0],d_cpu_60s=delta[1],d_lat95_ms=delta[2])
    if model.get('forecast_source','ridge')=='persistence':forecast=total
    else:
        forecast=max(0.,model['intercept']+math.fsum(model['coefficients'][k]*
            (features[k]-model['feature_mean'][k])/model['feature_scale'][k] for k in model['feature_names']))
    cap=model['capacity_rps_per_pod']
    values={'reactive':math.ceil(total*model['reactive_guard_margin']/cap),
            'latency':n+model['latency_guard_add_replicas'] if lat>model['latency_guard_ms'] else 0,
            'cpu':n+1 if cpu>model['cpu_guard'] else 0,
            'spike':n+model['spike_guard_add_replicas'] if delta[0]>model['spike_guard_delta_rps'] else 0}
    pred=math.ceil(forecast*model['scale_margin']/cap)
    if enabled:values['predict']=pred
    winner=max(values,key=values.get) if any(values.values()) else 'floor'
    desired=max(1,min(6,max(values.values())))
    down=desired<n and fallback(inputs['cpu_5m'],cpu)<.45 and fallback(inputs['lat95_5m_ms'],lat)<model['scale_down_lat95_guard_ms']
    action='scale_up' if desired>n else 'scale_down' if down else 'hold'
    target=desired if action=='scale_up' else n-1 if down else event['current_replicas']
    return {'predicted_rps':round(forecast,2),'predicted_replicas':pred,'winning_candidate':winner,
            'engine_action':action,'target':target,'pre_cooldown_desired':desired,
            **{k+'_guard_replicas':v for k,v in values.items() if k!='predict'}}


def validate_agent(path,groups,policy,model):
    events=[];parse_errors=[]
    for number,line in enumerate(path.read_text(encoding='utf-8').splitlines(),1):
        if not line.strip():continue
        try:events.append((number,json.loads(line)))
        except ValueError:parse_errors.append(number)
    mismatches=[];history=[];applied=0;observed_targets=[];unobserved=[];censored=[];winners=collections.Counter()
    cold=0;cooldown_violations=[];last_applied={};eligible=0
    spec=groups['replicas_spec','deployment=workload-cloud']
    for index,(line,e) in enumerate(events):
        expected=reference_decision(e,history,model,policy['prediction_enabled_in_decision'])
        if index<5:cold+=1
        else:
            eligible+=1
            for key,value in expected.items():
                if key=='target':continue
                actual=e.get(key)
                if actual!=value:mismatches.append({'line':line,'ts':e['ts'],'field':key,'saved':actual,'recomputed':value})
            final_target=expected['target'] if e['applied'] else e['current_replicas']
            if e['to_replicas']!=final_target:mismatches.append({'line':line,'field':'to_replicas','saved':e['to_replicas'],'recomputed':final_target})
        if e.get('arm_id')!=policy['arm_id']:mismatches.append({'line':line,'field':'arm_id','saved':e.get('arm_id'),'recomputed':policy['arm_id']})
        if not 1<=e['to_replicas']<=6:mismatches.append({'line':line,'field':'applied_or_held_bounds','saved':e['to_replicas']})
        winners[e.get('winning_candidate')]+=1
        if e['applied']:
            applied+=1;ts=epoch(e['ts']);action=e['engine_action']
            delay=policy['cooldowns']['scale_up_seconds' if action=='scale_up' else 'scale_down_seconds']
            # JSON event timestamps are truncated to seconds; allow <1 second rounding difference.
            if action in last_applied and ts-last_applied[action]<delay-1:cooldown_violations.append({'line':line,'action':action,'delta':ts-last_applied[action]})
            last_applied[action]=ts
            if any(ts-10<=t<=ts+30 and v==e['to_replicas'] for t,v in spec):observed_targets.append(line)
            else:
                detail={'line':line,'ts':e['ts'],'target':e['to_replicas'],'last_spec_sample_epoch':max(t for t,v in spec)}
                if max(t for t,v in spec)<ts+30:censored.append(detail)
                else:unobserved.append(detail)
    return {'events':len(events),'parse_error_lines':parse_errors,'history_warmup_excluded':cold,
            'oracle_checked_events':eligible,'decision_mismatches':mismatches,'applied_events':applied,
            'winning_candidates':dict(winners),'cooldown_violations':cooldown_violations,
            'applied_targets_observed_within_minus10_plus30_seconds':len(observed_targets),
            'targets_not_observed_in_tolerance':unobserved,
            'targets_unverifiable_due_to_window_end':censored,
            'limitation':'Fixed recorded inputs; first five cycles excluded from numerical replay because pre-log history is unavailable. Target observations are consistency checks, not proof of causality or readiness.'}


def write_csv(path,rows):
    if not rows:return
    with path.open('w',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)


def validate(output):
    output=output.resolve()
    if not output.is_relative_to(ROOT/'validation'):raise ValueError('output must be inside validation')
    output.mkdir(parents=True,exist_ok=True)
    manifest=read_csv(MANIFEST);saved=read_csv(ROOT/'results/final_cumulative_analysis_10block/run_level_results.csv')
    saved_by={r['run_id']:r for r in saved};identity=[];series_issues=[];run_results=[];rps_results=[];agents={};lifecycles={};recoveries=[];checks=[]
    def check(name,ok,detail):checks.append({'check':name,'status':'PASS' if ok else 'FAIL','detail':detail})
    check('manifest_size_and_unique_ids',len(manifest)==60 and len({r['run_id'] for r in manifest})==60,len(manifest))
    check('manifest_order_1_to_60',sorted(int(r['run_order']) for r in manifest)==list(range(1,61)),'accepted manifest run_order')
    check('saved_summary_identity',len(saved)==60 and len(saved_by)==60 and set(saved_by)=={r['run_id'] for r in manifest},'one summary per accepted run')
    blockarms=collections.defaultdict(list)
    schedules={}
    for file in ['schedule.json','schedule_blocks_4_5.json','schedule_blocks_6_10.json']:
        for r in read_json(ROOT/'results/core6_v1'/file)['schedule']:schedules[r['run_order']]=r
    sys.path.insert(0,str(ROOT/'experiments'))
    from metrics_source_resolver import resolve_metrics_source
    for row in manifest:
        rid=row['run_id'];block=int(row['block']);arm=row['arm'];blockarms[block].append(arm)
        directory=run_dir(block,rid);meta=read_json(directory/'meta.json');sch=schedules[int(row['run_order'])]
        expected={'run_id':rid,'arm':arm,'block_id':block,'repetition':int(row['rep']),'session_id':row['session_id'],
                  'traffic':'spike','work_n':'3000','k6_script':'workload/loadgen/k6-spike.js',
                  'warmup_seconds':30,'cooldown_seconds':60,'schedule_seed':20260710,'validity':row['original_validity']}
        for key,value in expected.items():
            if meta.get(key)!=value:identity.append({'run_id':rid,'field':key,'saved':meta.get(key),'expected':value})
        if (sch['arm'],sch['block_id'],sch['rep'])!=(arm,block,int(row['rep'])):identity.append({'run_id':rid,'field':'schedule'})
        if not epoch(meta['started_at'])<epoch(meta['t_start'])<epoch(meta['t_end']):identity.append({'run_id':rid,'field':'timestamp_order'})
        resolved=resolve_metrics_source(directory)
        if resolved.metrics_source!=row['metrics_source'] or not resolved.eligible_for_primary_analysis:identity.append({'run_id':rid,'field':'metrics_source','resolver':resolved.audit_row()})
        if resolved.effective_data_status!=row['effective_data_status']:identity.append({'run_id':rid,'field':'effective_data_status'})
        expected_inclusion='INCLUDED_PRIMARY_WITH_DISCLOSURE' if resolved.metrics_source=='recovered' else 'INCLUDED_PRIMARY'
        if row['eligible_for_primary_analysis']!='True' or row['inclusion_status']!=expected_inclusion:identity.append({'run_id':rid,'field':'manifest_eligibility','expected':expected_inclusion,'saved':row['inclusion_status']})
        path=resolved.metrics_path;raw=read_csv(path);groups=collections.defaultdict(list)
        for r in raw:
            try:
                t=float(r['ts']);v=float(r['value'])
                if not math.isfinite(t) or not math.isfinite(v):raise ValueError('nonfinite')
                groups[r['metric'],r['labels']].append((t,v))
            except (KeyError,ValueError):series_issues.append({'run_id':rid,'kind':'invalid_row','row':r})
        if REQUIRED-{k[0] for k in groups}:series_issues.append({'run_id':rid,'kind':'missing_metric_types'})
        start=epoch(meta['t_start']);end=epoch(meta['t_end'])
        for metric,label in [('replicas_status','deployment=workload-cloud'),('replicas_spec','deployment=workload-cloud'),
                             ('rps','tier=cloud'),('lat50_ms','tier=cloud'),('lat95_ms','tier=cloud'),('lat99_ms','tier=cloud')]:
            points=sorted(groups.get((metric,label),[]))
            if not points:series_issues.append({'run_id':rid,'kind':'missing_cloud_series','metric':metric});continue
            if len({t for t,v in points})!=len(points):series_issues.append({'run_id':rid,'kind':'duplicate_timestamps','metric':metric})
            gaps=[b[0]-a[0] for a,b in zip(points,points[1:])]
            if gaps and max(gaps)>30:series_issues.append({'run_id':rid,'kind':'series_gap_over30','metric':metric,'gap':max(gaps)})
            if abs(points[0][0]-start)>20 or abs(end-points[-1][0])>20:series_issues.append({'run_id':rid,'kind':'series_boundary_gap_over20','metric':metric,'start_gap':points[0][0]-start,'end_gap':end-points[-1][0]})
            if any(t<start or t>end for t,v in points):series_issues.append({'run_id':rid,'kind':'outside_window','metric':metric})
            if metric.startswith('replicas') and any(v!=int(v) or not 1<=v<=6 for t,v in points):series_issues.append({'run_id':rid,'kind':'replica_bounds','metric':metric})
        calculated=aggregates(groups);record={'run_id':rid,'block':block,'arm':arm,'metrics_source':resolved.metrics_source,'metrics_path':str(path.relative_to(ROOT))}
        for name,value in calculated.items():
            original=float(saved_by[rid][name]);tolerance={'lat95_mean_ms':.000501,'slo_violation_rate':.0000501,'replica_seconds':.00501,'scale_changes':0}[name]
            record[name+'_recomputed']=value;record[name+'_saved']=original;record[name+'_matches']=abs(value-original)<=tolerance
        run_results.append(record)
        text=(directory/'k6_stdout.log').read_text(encoding='utf-8')
        req=re.search(r'http_reqs\.+:\s+(\d+)\s+([\d.]+)/s',text)
        fail=re.search(r'http_req_failed\.+:\s+([\d.]+)%\s+(\d+)\s+out of\s+(\d+)',text)
        if not req or not fail:identity.append({'run_id':rid,'field':'k6_summary_missing'});continue
        count=int(req[1]);x=groups['rps','tier=cloud'];integral=integrate(x)
        rps_results.append({'run_id':rid,'block':block,'arm':arm,'source':resolved.metrics_source,'k6_requests':count,
            'k6_rate_per_second':float(req[2]),'k6_inferred_duration_seconds':count/float(req[2]),
            'export_window_seconds':end-start,'integrated_exported_rps':integral,'rps_to_k6_ratio':integral/count,
            'left_integral':integrate(x,'left'),'right_integral':integrate(x,'right'),
            'samples':len(x),'first_sample_gap_seconds':min(t for t,v in x)-start,
            'last_sample_gap_seconds':end-max(t for t,v in x),'k6_failure_fraction':float(fail[1])/100})
        if count!=int(saved_by[rid]['k6_http_reqs_count']) or float(fail[1])/100!=float(saved_by[rid]['k6_http_req_failed_rate']):identity.append({'run_id':rid,'field':'k6_summary_difference'})
        lifecycle_path=directory/'pod_lifecycle.jsonl'
        if lifecycle_path.exists():lifecycles[rid]=lifecycle(lifecycle_path)
        else:identity.append({'run_id':rid,'field':'missing_lifecycle_file'})
        if arm in {'G30','P30','F30'}:
            policy=yaml.safe_load((ROOT/f'agent/policies/ablation_{arm.lower()}.yaml').read_text(encoding='utf-8'))
            model=read_json(ROOT/'agent/policies'/policy['model_path'])
            log=directory/'agent_events.jsonl'
            if log.exists():agents[rid]=validate_agent(log,groups,policy,model)
            else:identity.append({'run_id':rid,'field':'missing_agent_log'})
        if resolved.metrics_source=='recovered':
            manifest_file=directory/'adjudication_manifest.json';m=read_json(manifest_file)
            recoveries.append({'run_id':rid,'resolver':resolved.audit_row(),'manifest':str(manifest_file.relative_to(ROOT)),
                'original_export_rows':len(read_csv(directory/'metrics.csv')),
                'selected_export_sha256':sha256(path),'saved_recovery_qc':read_json(directory/'metrics_recovery_qc.json'),
                'referenced_documents':{k:{'declared_path':v,'found_basename_anywhere':any(ROOT.rglob(Path(v).name))} for k,v in m.get('source_records',{}).items()}})
    check('ten_balanced_blocks',len(blockarms)==10 and all(len(v)==6 and set(v)==ARMS for v in blockarms.values()),dict(blockarms))
    check('identity_parameters_and_schedule',not identity,identity)
    check('independent_series_integrity',not series_issues,series_issues)
    for name in ['lat95_mean_ms','slo_violation_rate','replica_seconds','scale_changes']:
        wrong=[r['run_id'] for r in run_results if not r[name+'_matches']]
        check('saved_'+name,not wrong,{'matched_runs':len(run_results)-len(wrong),'mismatches':wrong})
    check('lifecycle_no_observed_restarts',not any(v['restart_violations'] for v in lifecycles.values()),{'files':len(lifecycles),'violations':{k:v for k,v in lifecycles.items() if v['restart_violations']}})
    check('agent_decision_oracle',not any(v['decision_mismatches'] or v['parse_error_lines'] for v in agents.values()),{'runs':len(agents),'events_checked':sum(v['oracle_checked_events'] for v in agents.values()),'mismatches':sum(len(v['decision_mismatches']) for v in agents.values())})
    check('agent_directional_cooldowns',not any(v['cooldown_violations'] for v in agents.values()),'integer timestamp tolerance: 1 second')
    check('agent_applied_targets_observed',not any(v['targets_not_observed_in_tolerance'] for v in agents.values()),'spec replicas within [-10,+30] seconds of applied event')
    censored={k:v['targets_unverifiable_due_to_window_end'] for k,v in agents.items() if v['targets_unverifiable_due_to_window_end']}
    checks.append({'check':'agent_end_of_window_target_confirmation','status':'BLOCKED' if censored else 'PASS',
                   'detail':censored or 'No unmatched actions censored by export end; raw files unchanged.'})
    arm_summary=read_csv(ROOT/'results/final_cumulative_analysis_10block/arm_summary.csv');arm_mismatches=[];arm_compared=0
    for row in arm_summary:
        metric=row['metric']
        if metric not in {'lat95_mean_ms','slo_violation_rate','replica_seconds','scale_changes'}:continue
        values=[r[metric+'_recomputed'] for r in run_results if r['arm']==row['arm']]
        estimates={'mean':statistics.mean(values),'median':statistics.median(values),'sd':statistics.stdev(values),
                   'min':min(values),'max':max(values),'n':len(values)}
        for name,value in estimates.items():
            arm_compared+=1
            # Saved arm tables use rounded run-level values; allow their rounding propagation.
            tolerance=0 if name=='n' else .001
            if abs(value-float(row[name]))>tolerance:arm_mismatches.append({'arm':row['arm'],'metric':metric,'statistic':name,'saved':row[name],'recomputed':value})
    check('saved_arm_summaries',not arm_mismatches,{'comparisons':arm_compared,'rounding_tolerance':.001,'mismatches':arm_mismatches})
    config_findings=[];policies={};models={}
    for arm in ['G30','P30','F30']:
        policy=yaml.safe_load((ROOT/f'agent/policies/ablation_{arm.lower()}.yaml').read_text(encoding='utf-8'));policies[arm]=policy
        models[arm]=read_json(ROOT/'agent/policies'/policy['model_path'])
        if policy['bounds']!={'min_replicas':1,'max_replicas':6} or policy['cooldowns']!={'scale_up_seconds':30,'scale_down_seconds':180} or policy['target']['deployment']!='workload-cloud':config_findings.append(arm)
    learned_fields=['feature_names','feature_mean','feature_scale','coefficients','intercept','capacity_rps_per_pod','scale_margin',
                    'reactive_guard_margin','latency_guard_ms','cpu_guard','spike_guard_delta_rps','spike_guard_add_replicas','latency_guard_add_replicas','scale_down_lat95_guard_ms']
    if any(models['G30'][k]!=models['P30'][k] or models['G30'][k]!=models['F30'][k] for k in learned_fields):config_findings.append('agent_model_invariant')
    if models['P30'].get('forecast_source')!='persistence' or policies['F30']['prediction_enabled_in_decision'] is not False:config_findings.append('agent_switches')
    hpa_behaviors=[]
    for arm,target,file in [('H50','50','hpa-custom.yaml'),('H100','100','hpa-custom-100.yaml'),('H115','115','hpa-custom-115.yaml')]:
        h=yaml.safe_load((ROOT/'testbed/manifests/hpa'/file).read_text())['spec'];hpa_behaviors.append(h['behavior'])
        if h['minReplicas']!=1 or h['maxReplicas']!=6 or h['scaleTargetRef']['name']!='workload-cloud' or h['metrics'][0]['pods']['target']['averageValue']!=target:config_findings.append(arm)
    if not all(h==hpa_behaviors[0] for h in hpa_behaviors):config_findings.append('hpa_behavior_invariant')
    check('saved_configuration_invariants',not config_findings,config_findings or 'six formal configurations, bounds, target selection, cooldowns and shared model/guard invariants match')
    original=read_csv(BASE/'runs.csv');accepted_ids={r['run_id'] for r in manifest}
    check('original18_subset_of60',len(original)==18 and all(r['run_id'] in accepted_ids for r in original),'18 + 12 + 30 = 60; matching saved run IDs')
    smoke_dir=ROOT/'validation/historical_qc/pod_lifecycle_smoke_20260710'
    smoke={p.name:lifecycle(p) for p in smoke_dir.glob('sub_test_*_pod_lifecycle.jsonl')}
    check('archived_smoke_detects_injected_restart',len(smoke)==2 and not smoke['sub_test_a_pod_lifecycle.jsonl']['restart_violations'] and len(smoke['sub_test_b_pod_lifecycle.jsonl']['restart_violations'])==1,smoke)
    # Inspect saved ServiceMonitor selectors; historical live targets are unavailable.
    services=list(yaml.safe_load_all((ROOT/'testbed/manifests/12-services.yaml').read_text()))
    monitor=yaml.safe_load((ROOT/'testbed/manifests/13-servicemonitor.yaml').read_text())
    labels=monitor['spec']['selector']['matchLabels']
    selected=[s['metadata']['name'] for s in services if all(s['metadata'].get('labels',{}).get(k)==v for k,v in labels.items())]
    duplicate_evidence={'confirmed':'Exported cloud RPS integral is approximately twice client request counts; no historical values have been divided or corrected.',
        'likely_explanation':'ServiceMonitor selects tier-specific and aggregate Services sharing pod endpoints; service/job copies are summed.',
        'selected_services_in_saved_configuration':selected,
        'unresolved':'Historical targets, rendered scrape configuration, raw labelled counters/buckets and exact deployed image/configuration hashes are unavailable. Duplicate historical scraping is not conclusively reconstructed.'}
    summary_discrepancies=[]
    doc=ROOT/'docs/historical_dissertation.docx'
    if doc.exists():
        ns={'w':'http://schemas.openxmlformats.org/wordprocessingml/2006/main'}
        with zipfile.ZipFile(doc) as z:tree=ET.fromstring(z.read('word/document.xml'))
        paras=[''.join(t.text or '' for t in p.findall('.//w:t',ns)) for p in tree.findall('.//w:p',ns)]
        for number,text in enumerate(paras):
            if ('Scaling down also requires' in text or 'confidence intervals consistently included zero' in text or 'Stage C introduced' in text):
                summary_discrepancies.append({'document':str(doc.relative_to(ROOT)),'paragraph_index_zero_based':number,'text':text})
    missing=[p for p in ['analysis/_lib.py','experiments/stage_a_analysis.py','experiments/cumulative_analysis.py',
                         'results/calibration/session_admission_log.csv','results/raw_v2_strongcloud'] if not (ROOT/p).exists()]
    report={'executed_at_utc':datetime.now(timezone.utc).isoformat(),'evidence_class':'NEW_RETROSPECTIVE_RESUBMISSION_VALIDATION',
        'checks':checks,'run_count':len(run_results),'agent_logs':agents,'lifecycle_logs':lifecycles,'recovery':recoveries,
        'rps':{'all60_range':[min(r['rps_to_k6_ratio'] for r in rps_results),max(r['rps_to_k6_ratio'] for r in rps_results)],
               'original18_range':[min(r['rps_to_k6_ratio'] for r in rps_results if r['block']<=3),max(r['rps_to_k6_ratio'] for r in rps_results if r['block']<=3)],
               **duplicate_evidence},'missing_historical_assets':missing,'document_passages_requiring_review':summary_discrepancies,
        'saved_sensitivity_rows_to_check_against_text':[r for r in read_csv(ROOT/'results/final_cumulative_analysis_10block/sensitivity_summary.csv') if r['comparison']=='G30_vs_F30' and r['metric']=='lat95_mean_ms'],
        'limitations':[
            'Tests and this validation were performed retrospectively; no pre-experiment validation claim is made.',
            'Current source/configuration agreement is not proof of exact historical deployed binaries; historical hashes are absent.',
            'TARGET_URL and actual HPA/adapter responses are not retained in run metadata; current mappings plus zero edge RPS support cloud targeting but do not prove every historical runtime setting.',
            'Independent summary checks reproduce stored estimators, including mean of windowed p95s, not request-level p95.',
            'Series boundary gaps are reported without interpolation. Counter resets cannot be audited from aggregate rates alone.',
            'Agent replay uses recorded inputs and cannot reconstruct counterfactual closed-loop performance.',
            'Initial five logged decisions per agent run are excluded from numerical replay because preceding history is not captured.',
            'Pod restart checks can miss transient failures between polls. Missing observations are not proof of health.',
            'Recovery completeness does not establish exact equivalence to an unavailable original export.',
            'Original cumulative analysis cannot execute as packaged because historical analysis modules are missing.',
            'No Kubernetes, Prometheus, Docker or k6 workload was started or contacted by this validation script.'
        ]}
    write_csv(output/'run_metric_comparisons.csv',run_results)
    write_csv(output/'rps_discrepancy_all60.csv',rps_results)
    (output/'offline_results.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    return report


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    result=validate(args.output)
    print(json.dumps({'checks':[(r['check'],r['status']) for r in result['checks']],'runs':result['run_count']},indent=2))
    raise SystemExit(0 if all(c['status']=='PASS' for c in result['checks']) else 1)
