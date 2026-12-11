import pytest
from skewjoin.tuning import select_profile, configure_method, AQE_KEYS, candidate_profiles


def record(profile,distribution,value,rep=0,eligible=True,phase='tuning',warmup=False):
    return dict(profile=profile,distribution=distribution,total_seconds=value,
                repetition=rep,comparison_eligible=eligible,phase=phase,warmup=warmup)


def test_equal_workload_weight_and_no_warmup_selection():
    rs=[record('a','uniform',1),record('a','hot',9),
        record('b','uniform',4),record('b','hot',4),
        record('b','hot',.001,-1,warmup=True)]
    result=select_profile(rs,['a','b'],['uniform','hot'],1)
    assert result['selected_profile']=='a'  # geometric mean 3 < 4; arithmetic mean differs


def test_invalid_strategy_candidate_excluded():
    rs=[record('broadcast','hot',.01,eligible=False),record('merge','hot',1)]
    assert select_profile(rs,['broadcast','merge'],['hot'],1)['selected_profile']=='merge'


def test_held_out_results_cannot_select_configuration():
    with pytest.raises(ValueError,match='Only validation'):
        select_profile([record('a','hot',1,phase='test')],['a'],['hot'],1)


@pytest.mark.parametrize('rs',[
    [],[record('a','hot',1),record('a','hot',2)],
    [record('a','hot',1,rep=1)],
])
def test_incomplete_or_duplicate_grid_rejected(rs):
    with pytest.raises(ValueError,match='Incomplete or duplicated'):
        select_profile(rs,['a'],['hot'],1)


def test_settings_do_not_leak_after_unrestricted_reference():
    class Conf:
        def __init__(self):self.values={}
        def set(self,k,v):self.values[k]=v
        def unset(self,k):self.values.pop(k,None)
    class Spark:conf=Conf()
    spark=Spark()
    defaults={k:'default' for k in AQE_KEYS}
    defaults['spark.sql.adaptive.autoBroadcastJoinThreshold']=None
    selected={k:'selected' for k in AQE_KEYS}
    selected['spark.sql.autoBroadcastJoinThreshold']='-1'
    selected['spark.sql.adaptive.autoBroadcastJoinThreshold']='-1'
    configure_method(spark,'aqe_default',selected,defaults)
    assert 'spark.sql.adaptive.autoBroadcastJoinThreshold' not in spark.conf.values
    configure_method(spark,'adaptive',selected,defaults)
    expected={**selected,'spark.sql.adaptive.enabled':'true'}
    assert spark.conf.values==expected


def test_declared_profiles_never_enable_main_hash_or_broadcast():
    profiles=candidate_profiles({k:'default' for k in AQE_KEYS})
    assert len(profiles)==6
    for p in profiles:
        assert set(p['settings'])==set(AQE_KEYS)
        assert p['settings']['spark.sql.autoBroadcastJoinThreshold']=='-1'
        assert p['settings']['spark.sql.adaptive.autoBroadcastJoinThreshold']=='-1'
        assert p['settings']['spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold']=='0'
