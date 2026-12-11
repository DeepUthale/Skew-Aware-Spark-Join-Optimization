import pytest
from skewjoin.final_study import select_candidate, paired_comparisons


def candidate(name,case='a',seconds=1,rep=0,phase='fixed_tuning',eligible=True):
    return dict(phase=phase,candidate=name,case_id=case,total_seconds=seconds,repetition=rep,
                comparison_eligible=eligible,warmup=False)


def test_validation_selection_weights_cases_equally_and_allows_factor_one():
    rows=[candidate('fixed_1','a',1),candidate('fixed_1','b',9),
          candidate('fixed_4','a',4),candidate('fixed_4','b',4)]
    result=select_candidate(rows,['fixed_1','fixed_4'],['a','b'],1,'fixed_tuning')
    assert result['selected_candidate']=='fixed_1'


def test_heldout_cannot_select_configuration():
    with pytest.raises(ValueError,match='validation'):
        select_candidate([candidate('a',phase='primary')],['a'],['a'],1,'fixed_tuning')


@pytest.mark.parametrize('rows',[[],[candidate('a'),candidate('a')],[candidate('a',rep=1)]])
def test_missing_or_duplicated_selection_repetitions_fail(rows):
    with pytest.raises(ValueError,match='Incomplete'):
        select_candidate(rows,['a'],['a'],1,'fixed_tuning')


def test_invalid_strategy_cannot_win():
    rows=[candidate('bad',seconds=.001,eligible=False),candidate('good',seconds=2)]
    assert select_candidate(rows,['bad','good'],['a'],1,'fixed_tuning')['selected_candidate']=='good'


def trial(case,method,seconds=1,rep=0,seed=42,rows=1000,settings=None):
    return dict(case_id=case,method=method,total_seconds=seconds,repetition=rep,warmup=False,
        comparison_eligible=method!='aqe_default',effective_sql=settings or {'AQE':True},
        phase='primary',distribution='single_hot',rows=rows,data_seed=seed,cores=2,heap_gb=2,partitions=16,
        sample_fraction=.1,target_rows=100,max_splits=8,replica_budget=32,fixed_factor=4)


def test_pairing_never_crosses_cases_or_includes_broadcast_reference():
    records=[trial('a','aqe',4),trial('a','adaptive',2),trial('b','aqe',1),
             trial('b','adaptive',2),trial('a','aqe_default',.001)]
    out=paired_comparisons(records)
    assert [(r['case_id'],r['aqe_over_salted_speedup']) for r in out]==[('a',2),('b',.5)]


@pytest.mark.parametrize('change',[{'seed':314},{'rows':2000},{'settings':{'AQE':False}}])
def test_mismatched_pair_fails_closed(change):
    out=paired_comparisons([trial('a','aqe',4),trial('a','adaptive',2,**change)])
    assert out[0]['paired_repetitions']==0
    assert out[0]['aqe_over_salted_speedup'] is None
