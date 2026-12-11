from pathlib import Path

import pytest

from skewjoin.plans import analyze_join_plans, classify_comparison


SMJ = 'HashAggregate\n+- SortMergeJoin [key#1], [key#2], Inner\n   :- Scan orders\n   +- Scan customers'
BHJ = SMJ.replace('SortMergeJoin', 'BroadcastHashJoin')


def adaptive(final, initial=SMJ, finalized=True):
    return (f'AdaptiveSparkPlan isFinalPlan={str(finalized).lower()}\n'
            f'+- == Final Plan ==\n{final}\n+- == Initial Plan ==\n{initial}')


def test_main_sort_merge_with_auxiliary_broadcasts_is_eligible():
    salted = ('HashAggregate\n+- *(8) SortMergeJoin [key#1, salt#2], [key#3, salt#4], Inner\n'
              '   :- *(5) BroadcastHashJoin [key#1], [key#5], LeftOuter, BuildRight, false\n'
              '   :  :- Scan orders\n   :  +- Scan lookup\n'
              '   +- *(6) BroadcastHashJoin [key#3], [key#6], LeftOuter, BuildRight, false\n'
              '      :- Scan customers\n      +- ReusedExchange lookup')
    result = analyze_join_plans(salted, adaptive(salted, salted))
    assert result['initial_join_strategy'] == result['final_join_strategy'] == 'sort_merge'
    assert result['contains_broadcast_hash_join']
    assert not result['main_join_broadcast']
    assert result['auxiliary_broadcast_join_count'] == 2
    assert classify_comparison('adaptive', result)['comparison_eligible']


def test_real_aqe_broadcast_conversion_is_excluded():
    result = analyze_join_plans('AdaptiveSparkPlan isFinalPlan=false\n'+SMJ, adaptive(BHJ))
    assert result['broadcast_transition'] == 'aqe_converted_to_broadcast'
    assert result['join_strategy_changed']
    assert result['final_join_strategy'] == 'broadcast_hash'
    assert not result['sort_merge_join']
    assert classify_comparison('aqe', result) == {
        'comparison_eligible': False, 'comparison_exclusion_reason': 'final_main_join_not_sort_merge'}


def test_planned_broadcast_is_not_called_a_switch():
    result = analyze_join_plans(BHJ, adaptive(BHJ, BHJ))
    assert result['broadcast_transition'] == 'planned_broadcast'
    assert not result['join_strategy_changed']
    assert classify_comparison('aqe_default', result)['comparison_exclusion_reason'] == 'default_planner_reference'


def test_initial_section_does_not_contaminate_final_detection():
    result = analyze_join_plans(SMJ, adaptive(BHJ, SMJ+'\n   +- AQEShuffleRead skewed'))
    assert result['final_join_strategy'] == 'broadcast_hash'
    assert not result['skew_join_split']


def test_initial_argument_with_final_and_initial_sections_uses_initial():
    result = analyze_join_plans(adaptive(BHJ, SMJ), adaptive(BHJ, SMJ))
    assert result['initial_join_strategy'] == 'sort_merge'
    assert result['broadcast_transition'] == 'aqe_converted_to_broadcast'


def test_ordinary_nonadaptive_is_eligible():
    result = analyze_join_plans(SMJ, SMJ)
    assert result['final_plan_is_final'] is None
    assert classify_comparison('ordinary', result)['comparison_eligible']
    assert not classify_comparison('aqe', result)['comparison_eligible']


def test_nonfinal_aqe_plan_is_excluded():
    result = analyze_join_plans(SMJ, adaptive(SMJ, finalized=False))
    assert classify_comparison('aqe', result)['comparison_exclusion_reason'] == 'adaptive_plan_not_final'


def test_default_reference_excluded_even_if_sort_merge():
    assert not classify_comparison('aqe_default', analyze_join_plans(SMJ, adaptive(SMJ)))['comparison_eligible']


@pytest.mark.parametrize('text', ['', 'Scan orders', 'UnknownJoin [key#1], [key#2], Inner'])
def test_unknown_main_join_excluded(text):
    result = analyze_join_plans(text, text)
    assert result['final_join_strategy'] == 'unknown'
    assert not classify_comparison('ordinary', result)['comparison_eligible']


def test_sibling_joins_are_ambiguous_even_with_unequal_depth():
    text = ('Union\n:- SortMergeJoin [key#1], [key#2], Inner\n:  :- Scan a\n:  +- Scan b\n'
            '+- Project [x]\n   +- BroadcastHashJoin [key#3], [key#4], Inner\n'
            '      :- Scan c\n      +- Scan d')
    result = analyze_join_plans(text, text)
    assert result['final_join_strategy'] == 'ambiguous'
    assert result['final_top_level_join_count'] == 2
    assert result['auxiliary_broadcast_join_count'] is None
    assert not classify_comparison('ordinary', result)['comparison_eligible']


def test_operator_names_in_expressions_do_not_become_joins():
    text = 'Project [SortMergeJoin#1, BroadcastHashJoin#2]\n+- Scan orders'
    assert analyze_join_plans(text, text)['final_join_strategy'] == 'unknown'


@pytest.mark.parametrize('marker', ['SortMergeJoin(skew=true)', 'SortMergeJoin isSkew=true'])
def test_skew_marker_is_reported(marker):
    result = analyze_join_plans(SMJ, adaptive(SMJ.replace('SortMergeJoin', marker)))
    assert result['skew_join_split']
    assert result['final_join_strategy'] == 'sort_merge'


def test_repeated_sections_fail_closed():
    result = analyze_join_plans(SMJ, adaptive(SMJ)+'\n== Final Plan ==\n'+SMJ)
    assert not classify_comparison('aqe', result)['comparison_eligible']


def test_only_initial_section_is_not_a_final_plan():
    result = analyze_join_plans(SMJ, 'AdaptiveSparkPlan isFinalPlan=false\n== Initial Plan ==\n'+SMJ)
    assert result['final_join_strategy'] == 'unknown'


def test_change_without_final_aqe_is_not_claimed_aqe_conversion():
    assert analyze_join_plans(SMJ, BHJ)['broadcast_transition'] == 'changed_to_broadcast_unverified'


def test_missing_initial_plan_does_not_invent_a_conversion():
    result = analyze_join_plans('', adaptive(BHJ))
    assert result['broadcast_transition'] == 'broadcast_observed_initial_unknown'
    assert not classify_comparison('aqe', result)['comparison_eligible']


def test_unknown_method_fails_closed():
    result = analyze_join_plans(SMJ, SMJ)
    assert classify_comparison('typo', result)['comparison_exclusion_reason'] == 'unknown_method'


def test_saved_salted_plan_tree_is_parsed():
    path = Path(__file__).resolve().parents[1]/'results/pilot_2026-10-27_verified/plans/single_hot__adaptive__0.txt'
    if not path.exists():
        pytest.skip('Saved pilot evidence not present in this checkout')
    text = path.read_text()
    result = analyze_join_plans(text, text)
    assert result['initial_join_strategy'] == result['final_join_strategy'] == 'sort_merge'
    assert result['auxiliary_broadcast_join_count'] == 2
    assert classify_comparison('adaptive', result)['comparison_eligible']
