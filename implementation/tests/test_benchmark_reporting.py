from skewjoin.benchmark import paired_comparisons,summarize_records

def r(method,time=1,rep=0,eligible=True,settings=None):
    return dict(distribution='hot',method=method,total_seconds=time,repetition=rep,warmup=False,
        comparison_eligible=eligible,effective_sql=settings or {'aqe':'true'},data_seed=42,
        sampling_seconds=0,skew_join_split=False,initial_join_strategy='sort_merge',
        final_join_strategy='sort_merge',broadcast_transition='no_broadcast')

def test_reference_never_enters_salting_effect_ratio():
    records=[r('aqe',4),r('adaptive',2),r('fixed',3),r('aqe_default',.001,eligible=False)]
    pairs=paired_comparisons(records)
    assert next(x for x in pairs if x['method']=='adaptive')['aqe_over_salted_speedup']==2
    summaries=summarize_records(records)
    ref=next(x for x in summaries if x['method']=='aqe_default')
    assert ref['comparison_group']=='reference_only' and ref['eligible_repetitions']==0

def test_mismatched_configuration_and_invalid_strategy_pairs_removed():
    records=[r('aqe',4),r('adaptive',2,settings={'aqe':'other'}),
             r('aqe',4,rep=1),r('adaptive',.01,rep=1,eligible=False)]
    result=next(x for x in paired_comparisons(records) if x['method']=='adaptive')
    assert result['paired_repetitions']==0 and result['aqe_over_salted_speedup'] is None
    assert result['excluded_repetitions']==[0,1]

def test_only_shared_eligible_repetitions_enter_ratio():
    records=[r('aqe',4),r('adaptive',2),r('aqe',100,rep=1,eligible=False),r('adaptive',1,rep=1)]
    result=next(x for x in paired_comparisons(records) if x['method']=='adaptive')
    assert result['paired_repetitions']==1 and result['aqe_over_salted_speedup']==2
