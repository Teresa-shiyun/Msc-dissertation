from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests
from orchestration_agent.metrics_client import PrometheusClient, WorkloadMetrics
from orchestration_agent import k8s_executor as ke


@pytest.mark.parametrize('value,expected',[('1.25',1.25),('0',0),('NaN',None),('+Inf',None),('-Inf',None),('bad',None)])
def test_prometheus_scalar_values(monkeypatch,response,value,expected):
    get=Mock(return_value=response({'status':'success','data':{'result':[{'value':[0,value]}]}}))
    monkeypatch.setattr(requests,'get',get)
    assert PrometheusClient('http://offline.invalid/',timeout=2).query('EXPR')==expected
    get.assert_called_once_with('http://offline.invalid/api/v1/query',params={'query':'EXPR'},timeout=2)


@pytest.mark.parametrize('payload',[
    {'status':'error','error':'bad'}, {'status':'success','data':{'result':[]}},
    {'status':'success','data':{'result':[{}]}},
    {'status':'success','data':{'result':[{'value':[]}]}},
])
def test_prometheus_errors_and_empty_values(monkeypatch,response,payload):
    monkeypatch.setattr(requests,'get',Mock(return_value=response(payload)))
    assert PrometheusClient('http://offline.invalid').query('x') is None


@pytest.mark.parametrize('error',[requests.Timeout,requests.ConnectionError,requests.HTTPError])
def test_prometheus_transport_errors(monkeypatch,error):
    monkeypatch.setattr(requests,'get',Mock(side_effect=error('synthetic failure')))
    assert PrometheusClient('http://offline.invalid').query('x') is None


@pytest.mark.safety
@pytest.mark.parametrize('payload',[{},[],{'status':'success'},{'status':'success','data':None},
    {'status':'success','data':{'result':[{'value':[0,None]}]}}])
def test_safety_malformed_prometheus_shapes_fail_closed(monkeypatch,response,payload):
    monkeypatch.setattr(requests,'get',Mock(return_value=response(payload)))
    assert PrometheusClient('http://offline.invalid').query('x') is None


def test_sample_queries_have_expected_windows_scope_and_units():
    client=Mock();client.query.side_effect=[.1,.2,.3,40,50,60]
    metrics=WorkloadMetrics(client,'workload','workload-cloud','cloud')
    s=metrics.sample();assert (s.cpu_30s,s.cpu_60s,s.cpu_5m,s.lat95_30s_ms,s.lat95_5m_ms,s.rps_per_pod)==(.1,.2,.3,40,50,60)
    queries=[c.args[0] for c in client.query.call_args_list]
    assert '[30s:10s]' in queries[0] and '[1m:10s]' in queries[1] and '[5m:10s]' in queries[2]
    assert 'resource="cpu"' in queries[0] and 'workload-cloud' in queries[0]
    assert '* 1000' in queries[3] and 'route="/work"' in queries[3]
    assert 'count(count by (pod)' in queries[5]


@pytest.mark.parametrize('in_cluster',[True,False])
def test_sdk_configuration_boundary_is_mocked(monkeypatch,in_cluster):
    inc=Mock();local=Mock();api=Mock()
    monkeypatch.setattr(ke.config,'load_incluster_config',inc)
    monkeypatch.setattr(ke.config,'load_kube_config',local)
    monkeypatch.setattr(ke.client,'AppsV1Api',Mock(return_value=api))
    ex=ke.K8sExecutor('workload','workload-cloud',in_cluster=in_cluster)
    assert ex.apps is api
    (inc if in_cluster else local).assert_called_once()
    (local if in_cluster else inc).assert_not_called()


def executor(dry_run=False):
    ex=ke.K8sExecutor.__new__(ke.K8sExecutor)
    ex.apps=Mock();ex.namespace='workload';ex.deployment='workload-cloud';ex.dry_run=dry_run
    return ex


@pytest.mark.parametrize('value,expected',[(3,3),(None,0),(0,0)])
def test_read_scale_subresource(value,expected):
    ex=executor();ex.apps.read_namespaced_deployment_scale.return_value=SimpleNamespace(spec=SimpleNamespace(replicas=value))
    assert ex.get_replicas()==expected
    ex.apps.read_namespaced_deployment_scale.assert_called_once_with('workload-cloud','workload')


def test_patch_payload_and_dry_run():
    ex=executor();ex.set_replicas(4)
    ex.apps.patch_namespaced_deployment_scale.assert_called_once_with(name='workload-cloud',namespace='workload',body={'spec':{'replicas':4}})
    ex=executor(True);ex.set_replicas(4);ex.apps.patch_namespaced_deployment_scale.assert_not_called()


@pytest.mark.parametrize('operation',['get_replicas','set_replicas'])
def test_sdk_failure_propagates_to_loop(operation):
    ex=executor();ex.apps.read_namespaced_deployment_scale.side_effect=TimeoutError('synthetic timeout')
    ex.apps.patch_namespaced_deployment_scale.side_effect=TimeoutError('synthetic timeout')
    with pytest.raises(TimeoutError):getattr(ex,operation)(*([3] if operation=='set_replicas' else []))
