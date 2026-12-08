import csv
import json
from unittest.mock import Mock

import pytest
import requests
import qc_checks as qc
import metrics_source_resolver as resolver
from pod_lifecycle import LifecycleTracker
from calibration_lib import compute_probe_cpu_pct,robust_stats,compute_allowance,stability_gate,check_probe_validity
from k6_log_parser import parse_k6_stdout_summary


@pytest.mark.parametrize('timestamps,ok',[([],False),([0,30],True),([0,30.001],False),([20,0,10,10],True)])
def test_gap_threshold(timestamps,ok):assert qc.check_no_prometheus_gap(timestamps)[0] is ok


@pytest.mark.parametrize('actual,ok',[(None,False),('50',True),('100',False)])
def test_hpa_target_identity(actual,ok):assert qc.check_hpa_target_matches(actual,'50')[0] is ok


def test_policy_identity():
    assert qc.check_policy_matches('policies/ablation_g30.yaml','policies/ablation_g30.yaml')[0]
    assert not qc.check_policy_matches('policies/ablation_p30.yaml','policies/ablation_g30.yaml')[0]


@pytest.mark.parametrize('text,ok',[('',False),('ts,metric,labels,value\n',False)])
def test_empty_exports_fail(tmp_path,text,ok):
    p=tmp_path/'metrics.csv';p.write_text(text);assert qc.check_metrics_csv_complete(p)[0] is ok


@pytest.mark.safety
def test_safety_partial_export_must_not_pass_completeness(tmp_path):
    p=tmp_path/'metrics.csv';p.write_text('ts,metric,labels,value\n0,rps,tier=cloud,100\n')
    assert not qc.check_metrics_csv_complete(p)[0]


@pytest.mark.safety
def test_safety_single_timestamp_cannot_establish_continuity():
    assert not qc.check_no_prometheus_gap([1000])[0]


def test_prometheus_preflight_uses_injected_http(response):
    healthy=response({});healthy.status_code=200
    result=response({'status':'success','data':{'result':[{'values':[[0,'1']]}]}})
    get=Mock(side_effect=[healthy,result])
    assert qc.check_prometheus_reachable_for_formal_cells('http://offline.invalid',get_fn=get)[0]
    assert get.call_count==2


def test_prometheus_preflight_timeout():
    assert not qc.check_prometheus_reachable_for_formal_cells('http://offline.invalid',get_fn=Mock(side_effect=requests.Timeout()))[0]


def pod(uid,count):return {'uid':uid,'name':uid,'restart_count':count,'phase':'Running','deletion_timestamp':None}


@pytest.mark.parametrize('ticks,ok',[
    ([[pod('old',2)],[pod('old',2),pod('new',0)],[pod('new',0)]],True),
    ([[pod('old',2)],[pod('old',3)]],False),
    ([[pod('old',0)],[pod('new',1)]],False),
])
def test_lifecycle_uid_semantics(ticks,ok):
    t=LifecycleTracker('workload','app=workload','workload')
    for i,items in enumerate(ticks):t.observe_samples(items,i*10)
    assert t.check_validity()[0] is ok


@pytest.mark.safety
def test_safety_no_pod_observations_cannot_prove_validity():
    assert not LifecycleTracker('workload','app=workload','workload').check_validity()[0]


def recovery_fixture(tmp_path):
    meta={'run_id':'fixture','validity':'invalid_needs_review','t_start':'2026-07-10T00:00:00Z','t_end':'2026-07-10T00:01:00Z'}
    manifest={'run_id':'fixture','adjudication_status':resolver.REQUIRED_ADJUDICATION_STATUS,
              'effective_data_status':resolver.REQUIRED_EFFECTIVE_DATA_STATUS,'effective_metrics_file':'recovered.csv',
              'eligible_for_primary_analysis':True,'window':{'t_start':meta['t_start'],'t_end':meta['t_end']}}
    (tmp_path/'meta.json').write_text(json.dumps(meta))
    epoch=resolver._parse_iso(meta['t_start'])
    with (tmp_path/'recovered.csv').open('w',newline='') as f:
        w=csv.writer(f);w.writerow(['ts','metric','labels','value'])
        for name in resolver.REQUIRED_METRICS:
            for dt in [0,10,20,30,40,50,60]:w.writerow([epoch+dt,name,'tier=cloud',1])
    return manifest


@pytest.mark.parametrize('change,expected',[
    ({},True),({'run_id':'other'},False),({'adjudication_status':'PENDING'},False),
    ({'effective_metrics_file':'../outside.csv'},False),({'effective_metrics_file':'metrics.csv'},False),
    ({'window':{'t_start':'wrong','t_end':'wrong'}},False),
])
def test_recovery_identity_and_path_checks(tmp_path,change,expected):
    m=recovery_fixture(tmp_path);m.update(change)
    (tmp_path/'adjudication_manifest.json').write_text(json.dumps(m))
    r=resolver.resolve_metrics_source(tmp_path)
    assert r.eligible_for_primary_analysis is expected
    assert (r.metrics_source=='recovered') is expected


@pytest.mark.safety
def test_safety_recovery_values_must_be_finite(tmp_path):
    m=recovery_fixture(tmp_path);p=tmp_path/'recovered.csv'
    text=p.read_text();p.write_text(text.replace(',1\n',',nan\n'))
    (tmp_path/'adjudication_manifest.json').write_text(json.dumps(m))
    assert not resolver.resolve_metrics_source(tmp_path).eligible_for_primary_analysis


def test_calibration_hand_calculations():
    assert compute_probe_cpu_pct([999,200,400])==30
    assert robust_stats([1,2,3,4,5])==(3,1,1.4826)
    assert compute_allowance(10,1,pct_of_centre=.15,floor=5)==5
    assert stability_gate([10,20,30,40],[10,20,30,40])[0]
    assert not stability_gate([10,20,30,41],[10,20,30,40])[0]


@pytest.mark.parametrize('change',[
    {'k6_exit_ok':False},{'cpu_samples':[]},{'pod_restarts_after':1},{'tunnel_alive':False},
    {'summary':{'fail_rate':.1,'achieved_rps':125,'p95_ms':20}},
    {'summary':{'fail_rate':0,'achieved_rps':122.4,'p95_ms':20}},
])
def test_calibration_validity_failure_reasons(change):
    args=dict(k6_exit_ok=True,summary={'fail_rate':0,'achieved_rps':125,'p95_ms':20},target_rps=125,
              cpu_samples=[200],pod_restarts_before=0,pod_restarts_after=0,tunnel_alive=True)
    args.update(change);assert not check_probe_validity(**args)[0]


@pytest.mark.parametrize('unit,value,expected',[('µs','500',.5),('ms','20',20),('s','2',2000)])
def test_k6_latency_unit_conversion(unit,value,expected):
    s=f'http_req_duration...: avg={value}{unit} min=0ms med=1ms max=2s p(90)=1ms p(95)={value}{unit}'
    assert parse_k6_stdout_summary(s)['lat_p95_ms']==expected


def test_missing_k6_fields_are_not_fabricated():
    assert all(v is None for v in parse_k6_stdout_summary('incomplete log').values())
