"""Shared fixtures for original-code and isolated-repair unit tests."""
import importlib.util
import socket
import subprocess
import sys
import types
from pathlib import Path
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.dont_write_bytecode = True
sys.path[:0] = [str(ROOT / "agent/src"), str(ROOT / "experiments"),
                str(ROOT / "results/calibration"), str(ROOT / "validation/scripts")]

# Mock SDK imports when Kubernetes is unavailable; tests provide explicit clients.
if importlib.util.find_spec("kubernetes") is None:
    sdk = types.ModuleType("kubernetes")
    def unavailable(*args, **kwargs):
        raise AssertionError("SDK unavailable: test must explicitly mock this boundary")
    sdk.client = types.SimpleNamespace(AppsV1Api=unavailable)
    sdk.config = types.SimpleNamespace(load_incluster_config=unavailable,
                                       load_kube_config=unavailable)
    sys.modules["kubernetes"] = sdk


@pytest.fixture(autouse=True)
def prohibit_external_activity(monkeypatch):
    def prohibited(*args, **kwargs):
        raise AssertionError("Network/process activity prohibited in offline unit tests")
    monkeypatch.setattr(socket.socket, "connect", prohibited)
    monkeypatch.setattr(subprocess, "Popen", prohibited)


@pytest.fixture
def sample():
    from orchestration_agent.metrics_client import MetricSamples
    def build(**overrides):
        values = dict(cpu_30s=.2, cpu_60s=.2, cpu_5m=.2,
                      lat95_30s_ms=20., lat95_5m_ms=20., rps_per_pod=0.)
        values.update(overrides)
        return MetricSamples(**values)
    return build


@pytest.fixture
def model():
    from orchestration_agent.predictive_engine import PredictiveModel
    def build(**overrides):
        values = dict(feature_names=[], feature_mean={}, feature_scale={}, coefficients={},
                      intercept=0., capacity_rps_per_pod=125., scale_margin=1.10,
                      latency_guard_ms=120., cpu_guard=.8, reactive_guard_margin=1.25,
                      spike_guard_delta_rps=100., spike_guard_add_replicas=2,
                      latency_guard_add_replicas=1, scale_down_lat95_guard_ms=150.)
        values.update(overrides)
        return PredictiveModel(**values)
    return build


@pytest.fixture
def response():
    def build(payload):
        r = Mock()
        r.json.return_value = payload
        return r
    return build
