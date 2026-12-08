import json
import math
from dataclasses import asdict

import pytest
from orchestration_agent.predictive_engine import (
    PredictiveState, _predict, _forecast_total_rps, load_model,
)


def test_ridge_hand_calculated_standardisation(model):
    # 10 + 3*((14-10)/2) - 2*((8-4)/4) = 14.
    m = model(feature_names=["a", "b"], feature_mean={"a":10,"b":4},
              feature_scale={"a":2,"b":4}, coefficients={"a":3,"b":-2}, intercept=10)
    assert _predict(m, {"a":14,"b":8,"unused":999}) == 14


@pytest.mark.parametrize("intercept,expected", [(-5,0),(0,0),(25,25)])
def test_nonnegative_forecast(model, intercept, expected):
    assert _predict(model(intercept=intercept), {}) == expected


@pytest.mark.parametrize("observed,expected", [(0,0),(50,50),(-10,0)])
def test_persistence_ignores_ridge_coefficients(model, observed, expected):
    assert _forecast_total_rps(model(forecast_source="persistence", intercept=999), {}, observed) == expected


def test_history_retains_six_latest_observations():
    s = PredictiveState()
    for i in range(9): s.update(total_rps=i, cpu=i/10, lat95_ms=i*10)
    assert s.total_rps_history == [3,4,5,6,7,8]
    assert s.deltas() == {"d_total_rps":5,"d_cpu_60s":pytest.approx(.5),"d_lat95_ms":50}


@pytest.mark.parametrize("xs,expected", [([],0),([1],0),([1,3],2),([1,3,6],3),([1,3,6,10],9)])
def test_delta_characterises_existing_window(xs, expected):
    assert PredictiveState._delta(xs, 0) == expected


def test_model_roundtrip_and_missing_file(tmp_path, model):
    p=tmp_path/'model.json';p.write_text(json.dumps(asdict(model())), encoding='utf-8')
    assert load_model(p) == model()
    with pytest.raises(FileNotFoundError): load_model(tmp_path/'absent.json')


@pytest.mark.parametrize("content,error", [('bad json',ValueError),('{}',KeyError)])
def test_missing_required_model_information_rejected(tmp_path, content, error):
    p=tmp_path/'bad.json';p.write_text(content, encoding='utf-8')
    with pytest.raises(error): load_model(p)


@pytest.mark.safety
@pytest.mark.parametrize("patch", [
    {"capacity_rps_per_pod":0}, {"capacity_rps_per_pod":-1},
    {"intercept":float('nan')}, {"intercept":float('inf')},
    {"forecast_source":"misspelled"},
    {"feature_names":["x"],"coefficients":{},"feature_mean":{},"feature_scale":{}},
    {"feature_names":["x"],"coefficients":{"x":1},"feature_mean":{"x":0},"feature_scale":{"x":0}},
])
def test_safety_invalid_model_rejected_before_control(tmp_path, model, patch):
    """Proposed safety contract; absent original validation is recorded as failure."""
    data=asdict(model());data.update(patch)
    p=tmp_path/'invalid.json';p.write_text(json.dumps(data), encoding='utf-8')
    with pytest.raises((ValueError,TypeError,KeyError)): load_model(p)


@pytest.mark.safety
def test_safety_unknown_forecast_source_rejected(model):
    with pytest.raises(ValueError): _forecast_total_rps(model(forecast_source='typo'),{},10)


@pytest.mark.safety
def test_safety_missing_ridge_feature_is_not_silently_zero(model):
    m=model(feature_names=['x'], coefficients={'x':1}, feature_mean={'x':0}, feature_scale={'x':1})
    with pytest.raises((ValueError,KeyError)): _predict(m,{})


@pytest.mark.safety
def test_safety_nonfinite_forecast_does_not_escape(model):
    value=_predict(model(intercept=float('inf')), {})
    assert math.isfinite(value), 'Nonfinite output must be rejected or bounded before replica conversion'
