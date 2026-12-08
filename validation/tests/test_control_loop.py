"""Control-loop tests with a fake clock and mocked API calls."""
import signal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from orchestration_agent import main as control
from orchestration_agent.decision_engine import Decision


def run_loop(monkeypatch,sample,actions,times,patch_failures=(),read_failures=(),sample_failure=None):
    handlers={};events=[];attempts=[];state={'tick':0,'closed':False,'wall':1000}
    monkeypatch.setattr(control.signal,'signal',lambda s,f:handlers.__setitem__(s,f))
    monkeypatch.setattr(control,'time',SimpleNamespace(time=lambda:state['wall'],monotonic=lambda:0.,sleep=lambda n:None))
    ex=Mock()
    def read():
        i=state['tick'];state['tick']+=1
        if i>=len(actions):raise AssertionError('test loop exceeded bounded ticks')
        state['wall']=1000+times[i]
        if i in read_failures:
            if i==len(actions)-1:handlers[signal.SIGTERM](signal.SIGTERM,None)
            raise TimeoutError('synthetic read failure')
        return 3
    def patch(n):
        i=state['tick']-1;attempts.append((times[i],n))
        if i in patch_failures:raise TimeoutError('synthetic patch failure')
    ex.get_replicas.side_effect=read;ex.set_replicas.side_effect=patch
    monkeypatch.setattr(control,'K8sExecutor',Mock(return_value=ex))
    monkeypatch.setattr(control,'PrometheusClient',Mock())
    metrics=Mock();metrics.sample.side_effect=sample_failure if sample_failure else lambda:sample()
    monkeypatch.setattr(control,'WorkloadMetrics',Mock(return_value=metrics))
    def decision(*args):
        action=actions[state['tick']-1]
        return Decision(action,3,4 if action=='scale_up' else 2,'fixture',sample())
    monkeypatch.setattr(control,'decide',decision)
    def emit(**kw):
        events.append(kw)
        if state['tick']==len(actions):handlers[signal.SIGTERM](signal.SIGTERM,None)
    logger=SimpleNamespace(emit=emit,close=lambda:state.__setitem__('closed',True))
    monkeypatch.setattr(control,'EventLog',lambda f:logger)
    policy={'target':{'namespace':'workload','deployment':'workload-cloud'},'bounds':{'min_replicas':1,'max_replicas':6},
            'cooldowns':{'scale_up_seconds':30,'scale_down_seconds':180}}
    control._run_loop(policy,control.Path('unused.yaml'),'http://offline.invalid',10,False,None)
    return events,attempts,state


@pytest.mark.parametrize('action,boundary',[('scale_up',30),('scale_down',180)])
def test_directional_cooldown_before_and_at_boundary(monkeypatch,sample,action,boundary):
    events,attempts,state=run_loop(monkeypatch,sample,[action]*3,[0,boundary-.001,boundary])
    assert [e['applied'] for e in events]==[True,False,True]
    assert events[1]['action']=='suppressed_by_cooldown'
    assert len(attempts)==2 and state['closed']


def test_opposite_directions_have_independent_timers(monkeypatch,sample):
    events,_,_=run_loop(monkeypatch,sample,['scale_up','scale_down'],[0,10])
    assert all(e['applied'] for e in events)


def test_failed_patch_does_not_claim_application_or_start_cooldown(monkeypatch,sample):
    events,attempts,_=run_loop(monkeypatch,sample,['scale_up']*2,[0,10],patch_failures=(0,))
    assert [e['applied'] for e in events]==[False,True]
    assert events[0]['to_replicas']==3 and events[0]['cooldown_until_epoch'] is None
    assert len(attempts)==2


def test_failed_replica_read_skips_decision_and_recovers(monkeypatch,sample):
    events,attempts,_=run_loop(monkeypatch,sample,['scale_up']*2,[0,10],read_failures=(0,))
    assert len(events)==1 and len(attempts)==1


@pytest.mark.safety
def test_safety_unexpected_sampling_failure_should_not_terminate_loop(monkeypatch,sample):
    # A graceful bounded shutdown is supplied by the final read failure.
    run_loop(monkeypatch,sample,['hold','hold'],[0,10],read_failures=(1,),sample_failure=ValueError('malformed sample'))


@pytest.mark.safety
@pytest.mark.parametrize('bounds',[{'min_replicas':6,'max_replicas':1},{'min_replicas':0,'max_replicas':6}])
def test_safety_invalid_bounds_rejected(bounds):
    with pytest.raises(ValueError):control._build_bounds({'bounds':bounds})


def test_unknown_mode_rejected_before_api_construction():
    policy={'target':{'namespace':'workload','deployment':'workload-cloud'},'mode':'typo'}
    with pytest.raises(ValueError,match='unknown policy mode'):
        control._run_loop(policy,control.Path('unused'),'http://offline.invalid',10,False,None)
