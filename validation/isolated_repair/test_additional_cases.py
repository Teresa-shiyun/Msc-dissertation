"""Additional regression cases for the isolated repair."""
import sys, csv, json, math
from pathlib import Path
from unittest.mock import Mock,patch
import pytest
from orchestration_agent.predictive_engine import _predict, load_model, PredictiveState,decide_predictive_guarded
from orchestration_agent.metrics_client import WorkloadMetrics,PrometheusClient
from orchestration_agent.decision_engine import Bounds
import qc_checks

def test_nonfinite_prediction_rejected_before_replica_conversion(model):
    with pytest.raises(ValueError,match='nonfinite forecast'):
        _predict(model(intercept=float('inf')),{})

@pytest.mark.parametrize('x,gap_ok,window_ok',[([],False,False),([30],True,False),([20,30,40],True,False),([0,10,20,30,40,50,60],True,True),([0,40,60],False,True)])
def test_gap_and_endpoint_coverage(x,gap_ok,window_ok):
    assert qc_checks.check_no_prometheus_gap(x)[0] == gap_ok
    assert bool(x and min(x)==0 and max(x)==60)==window_ok

@pytest.mark.parametrize('short,expected',[(149,'scale_down'),(150,'hold'),(151,'hold'),(None,'scale_down')])
def test_latency_fallback_from_empty_history(sample,model,short,expected):
    s=sample(lat95_5m_ms=None,lat95_30s_ms=short)
    m=model(latency_guard_ms=1000,scale_down_lat95_guard_ms=150)
    decision=decide_predictive_guarded(s,4,model=m,state=PredictiveState(),bounds=Bounds(1,6),prediction_enabled=True)
    assert decision.action==expected
    assert decision.to_replicas==(3 if expected=='scale_down' else 4)

@pytest.mark.parametrize('raw,expected',[('-1',-1),('NaN',None),('+Inf',None)])
def test_api_numeric_boundary(raw,expected,response,monkeypatch):
    monkeypatch.setattr('requests.get',Mock(return_value=response({'status':'success','data':{'result':[{'value':[0,raw]}]}})))
    assert PrometheusClient('http://offline.invalid').query('x')==expected

def test_invalid_model_coefficient_before_control(tmp_path,model):
    from dataclasses import asdict
    d=asdict(model());d['coefficients']={'x':float('inf')}
    p=tmp_path/'model.json';p.write_text(json.dumps(d))
    with pytest.raises(ValueError,match='nonfinite model parameter'):load_model(p)

