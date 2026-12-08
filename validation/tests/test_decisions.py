from dataclasses import replace
from pathlib import Path

import pytest
import yaml
from orchestration_agent.decision_engine import Bounds, decide
from orchestration_agent.predictive_engine import (
    PredictiveState, decide_predictive_guarded, decide_predictive, load_model,
)

ROOT=Path(__file__).resolve().parents[2]


def guarded(sample, model, replicas=2, state=None, enabled=True):
    return decide_predictive_guarded(sample, replicas, model=model,
        state=state or PredictiveState(), bounds=Bounds(1,6), prediction_enabled=enabled)


@pytest.mark.parametrize('rps,desired', [(100,1),(100.0001,2),(200,2),(200.0001,3),(10000,6)])
def test_reactive_rounding_and_ceiling(sample, model, rps, desired):
    d=guarded(sample(rps_per_pod=rps),model(),replicas=1,enabled=False)
    assert d.to_replicas == desired


@pytest.mark.parametrize('field,value,triggered', [
    ('cpu_60s',.8,False),('cpu_60s',.80001,True),
    ('lat95_30s_ms',120,False),('lat95_30s_ms',120.001,True),
])
def test_protection_strict_boundaries(sample, model, field, value, triggered):
    d=guarded(sample(**{field:value}),model())
    key='cpu_guard_triggered' if field.startswith('cpu') else 'latency_guard_triggered'
    assert d.extra[key] is triggered
    assert d.action == ('scale_up' if triggered else 'scale_down')


@pytest.mark.parametrize('delta,triggered', [(100,False),(100.001,True)])
def test_spike_delta_boundary(sample, model, delta, triggered):
    state=PredictiveState();state.update(total_rps=0,cpu=.2,lat95_ms=20)
    d=guarded(sample(rps_per_pod=delta/2),model(),state=state)
    assert d.extra['spike_guard_triggered'] is triggered
    assert d.extra['spike_guard_replicas'] == (4 if triggered else 0)


def test_forecast_can_win_and_is_excluded_in_f30(sample, model):
    m=model(intercept=400)
    g=guarded(sample(),m);f=guarded(sample(),m,enabled=False)
    assert (g.action,g.to_replicas,g.extra['winning_candidate']) == ('scale_up',4,'predict')
    assert (f.action,f.to_replicas) == ('scale_down',1)
    assert f.extra['predicted_rps']==400 and not f.extra['prediction_enabled_in_decision']


@pytest.mark.parametrize('current_rps', [0,1,50,100,125,300,1000])
def test_persistence_cannot_exceed_larger_reactive_margin(sample, model, current_rps):
    d=guarded(sample(rps_per_pod=current_rps/2),model(forecast_source='persistence'))
    assert d.extra['predicted_replicas'] <= d.extra['reactive_guard_replicas']
    assert d.extra['winning_candidate'] != 'predict'


@pytest.mark.parametrize('kind', ['reactive','latency','cpu'])
def test_named_candidate_tie_priority(sample, model, kind):
    if kind=='reactive': s=sample(rps_per_pod=100);m=model(intercept=200)
    elif kind=='latency': s=sample(cpu_60s=.9,lat95_30s_ms=121);m=model(intercept=300)
    else: s=sample(cpu_60s=.9);m=model(intercept=300)
    d=guarded(s,m)
    assert d.extra['winning_candidate']==kind


@pytest.mark.parametrize('replicas',range(1,7))
@pytest.mark.parametrize('rps',[0,50,5000])
def test_valid_inputs_always_respect_formal_bounds(sample,model,replicas,rps):
    assert 1<=guarded(sample(rps_per_pod=rps),model(),replicas).to_replicas<=6


@pytest.mark.parametrize('cpu,lat,action',[(.4499,149.99,'scale_down'),(.45,20,'hold'),(.2,150,'hold'),(.2,120,'scale_down')])
def test_scale_down_uses_saved_150ms_guard_and_one_step(sample,model,cpu,lat,action):
    d=guarded(sample(cpu_5m=cpu,lat95_5m_ms=lat),model(),replicas=4)
    assert d.action==action
    assert d.to_replicas==(3 if action=='scale_down' else 4)


def test_formal_configuration_isolation():
    policies={a:yaml.safe_load((ROOT/f'agent/policies/ablation_{a.lower()}.yaml').read_text()) for a in ['G30','P30','F30']}
    for p in policies.values():
        assert p['bounds']=={'min_replicas':1,'max_replicas':6}
        assert p['cooldowns']=={'scale_up_seconds':30,'scale_down_seconds':180}
        assert p['target']['deployment']=='workload-cloud'
    models={a:load_model(ROOT/'agent/policies'/p['model_path']) for a,p in policies.items()}
    assert models['G30']==models['F30']
    assert replace(models['P30'],forecast_source='ridge')==models['G30']
    assert policies['F30']['prediction_enabled_in_decision'] is False


@pytest.mark.parametrize('fields,rule,to',[
    ({'lat95_30s_ms':501},'R1_emergency',3),
    ({'cpu_30s':.81,'cpu_60s':.7},'R1_emergency',3),
    ({'cpu_60s':.66},'R2_cpu_high',3),
    ({'cpu_60s':.65},'R3_idle',1),
    ({'cpu_5m':.25},'no_match',2),
])
def test_threshold_controller_rules(sample,fields,rule,to):
    d=decide(sample(**fields),2,Bounds(1,6));assert (d.rule_matched,d.to_replicas)==(rule,to)


def test_legacy_predictive_hotness_safeguard(sample,model):
    d=decide_predictive(sample(cpu_60s=.9),2,model=model(),state=PredictiveState(),bounds=Bounds(1,6))
    assert (d.to_replicas,d.extra['winning_candidate'])==(3,'hotness_safeguard')


@pytest.mark.safety
@pytest.mark.parametrize('enabled',[True,False])
def test_safety_monitoring_outage_must_not_cause_scale_down(sample,model,enabled):
    s=sample(**{k:None for k in ['cpu_30s','cpu_60s','cpu_5m','lat95_30s_ms','lat95_5m_ms','rps_per_pod']})
    assert guarded(s,model(),replicas=4,enabled=enabled).action!='scale_down'


@pytest.mark.safety
@pytest.mark.parametrize('value',[float('nan'),float('inf'),-10])
def test_safety_invalid_monitoring_sample_rejected(sample,model,value):
    with pytest.raises((ValueError,TypeError)):
        guarded(sample(rps_per_pod=value),model())
