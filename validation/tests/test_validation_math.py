import pytest
from offline_validate import integrate,aggregates


@pytest.mark.parametrize('method,expected',[('trapezoid',50),('left',40),('right',60)])
def test_integral_uniform_timestamps_hand_calculated(method,expected):
    # (0,1),(10,3),(20,3): trapezoid = 20+30=50 requests.
    assert integrate([(0,1),(10,3),(20,3)],method)==expected


def test_integral_uses_actual_nonuniform_spacing():
    assert integrate([(0,1),(5,3),(20,3)])==55


def test_independent_summary_estimators_have_known_answers():
    groups={('lat95_ms','tier=cloud'):[(0,100),(10,200),(20,300)],
            ('replicas_status','deployment=workload-cloud'):[(0,1),(10,3),(20,3)]}
    result=aggregates(groups)
    assert result=={'lat95_mean_ms':200,'slo_violation_rate':1/3,'replica_seconds':50,'scale_changes':1}
