"""Inspect the main join in Spark's initial and final physical-plan text.

This parser targets Spark's indented ``executedPlan().toString()`` output, not
arbitrary EXPLAIN formats. The main join is the unique join with no join ancestor
in that tree. Broadcast joins below it are auxiliary salt-lookup joins and do
not change the main comparison's strategy. Unknown or ambiguous plans are
excluded rather than guessed. Keep the raw plans alongside these diagnostics.
"""
from __future__ import annotations

import re


_STRATEGIES = {
    'SortMergeJoin': 'sort_merge',
    'BroadcastHashJoin': 'broadcast_hash',
    'ShuffledHashJoin': 'shuffled_hash',
    'BroadcastNestedLoopJoin': 'broadcast_nested_loop',
    'CartesianProduct': 'cartesian',
}
_BROADCAST = {'broadcast_hash', 'broadcast_nested_loop'}
_NODE = re.compile(r'^(?P<prefix>[ :|+\-]*)(?:\*\(\d+\)\s+)?(?P<op>[A-Za-z][A-Za-z0-9]*)\b')
_ADAPTIVE = re.compile(r'^AdaptiveSparkPlan\s+isFinalPlan=(true|false)\b', re.MULTILINE)


def _body(text: str, which: str) -> tuple[str, list[str]]:
    if not isinstance(text, str) or not text.strip():
        return '', [f'{which} plan text is missing']
    final_marker, initial_marker = '== Final Plan ==', '== Initial Plan =='
    if text.count(final_marker) > 1 or text.count(initial_marker) > 1:
        return '', [f'{which} plan has repeated plan-section markers']
    if which == 'initial' and initial_marker in text:
        return text.split(initial_marker, 1)[1], []
    if which == 'final' and final_marker in text:
        return text.split(final_marker, 1)[1].split(initial_marker, 1)[0], []
    if which == 'final' and initial_marker in text:
        return '', ['final plan contains only an initial-plan section']
    return text, []


def _inspect(body: str) -> dict:
    # Prefix width is Spark's tree indentation. Code-generation markers such
    # as *(7) have variable width, so they must not participate in tree depth.
    stack: list[tuple[int, bool]] = []
    roots: list[tuple[str, str]] = []
    all_joins: list[str] = []
    for line in body.splitlines():
        match = _NODE.match(line)
        if match is None:
            continue
        depth, op = len(match['prefix']), match['op']
        while stack and stack[-1][0] >= depth:
            stack.pop()
        is_join = op in _STRATEGIES or op.endswith('Join')
        if is_join:
            all_joins.append(op)
            if not any(join for _, join in stack):
                roots.append((op, line.strip()))
        stack.append((depth, is_join))
    if len(roots) != 1:
        strategy = 'ambiguous' if len(roots) > 1 else 'unknown'
        op = None
    else:
        op = roots[0][0]
        strategy = _STRATEGIES.get(op, 'unknown')
    return dict(strategy=strategy, operator=op, root_count=len(roots),
                root_line=roots[0][1] if len(roots) == 1 else None,
                all_joins=all_joins)


def analyze_join_plans(initial_plan: str, final_plan: str) -> dict:
    """Return serializable initial/final main-join diagnostics.

    Strategies are ``sort_merge``, ``broadcast_hash``, ``shuffled_hash``,
    ``broadcast_nested_loop``, ``cartesian``, ``unknown``, or ``ambiguous``.
    ``final_plan_is_final`` is None for nonadaptive plans. A broadcast transition
    is called ``aqe_converted_to_broadcast`` only with a known nonbroadcast
    initial strategy and a finalized adaptive final plan. Initial broadcast is
    reported as ``planned_broadcast`` rather than a switch.

    ``contains_broadcast_hash_join`` includes auxiliary lookups, while
    ``main_join_broadcast`` and ``sort_merge_join`` describe only the main join.
    This distinction prevents lookup broadcasts from excluding valid salted
    sort-merge trials. ``auxiliary_broadcast_join_count`` is None when no unique
    main join is identified.
    """
    initial_body, initial_warnings = _body(initial_plan, 'initial')
    final_body, final_warnings = _body(final_plan, 'final')
    before, after = _inspect(initial_body), _inspect(final_body)
    warnings = initial_warnings + final_warnings
    for phase, result in [('initial', before), ('final', after)]:
        if result['strategy'] in {'unknown', 'ambiguous'}:
            warnings.append(f"{phase} main join is {result['strategy']}; top-level join count={result['root_count']}")
    adaptive_matches = _ADAPTIVE.findall(final_plan if isinstance(final_plan, str) else '')
    adaptive = bool(adaptive_matches)
    is_final = (adaptive_matches[0] == 'true') if len(adaptive_matches) == 1 else None
    if len(adaptive_matches) > 1:
        warnings.append('final plan has multiple root adaptive-plan markers')
    final_broadcast = after['strategy'] in _BROADCAST
    initial_broadcast = before['strategy'] in _BROADCAST
    if not final_broadcast:
        transition = 'no_broadcast'
    elif initial_broadcast:
        transition = 'planned_broadcast'
    elif before['strategy'] in {'unknown', 'ambiguous'}:
        transition = 'broadcast_observed_initial_unknown'
    elif adaptive and is_final:
        transition = 'aqe_converted_to_broadcast'
    else:
        transition = 'changed_to_broadcast_unverified'
    total_broadcast = sum(op in ('BroadcastHashJoin', 'BroadcastNestedLoopJoin') for op in after['all_joins'])
    return dict(
        initial_join_strategy=before['strategy'], final_join_strategy=after['strategy'],
        initial_join_operator=before['operator'], final_join_operator=after['operator'],
        initial_main_join_line=before['root_line'], final_main_join_line=after['root_line'],
        initial_top_level_join_count=before['root_count'], final_top_level_join_count=after['root_count'],
        main_join_broadcast=final_broadcast,
        broadcast_transition=transition,
        join_strategy_changed=before['strategy'] != after['strategy'],
        final_plan_is_adaptive=adaptive, final_plan_is_final=is_final,
        sort_merge_join=after['strategy'] == 'sort_merge',
        contains_broadcast_hash_join='BroadcastHashJoin' in after['all_joins'],
        auxiliary_broadcast_join_count=(total_broadcast-int(final_broadcast)
                                        if after['root_count'] == 1 else None),
        # The full final subtree is searched, never the stale initial section.
        skew_join_split=bool(re.search(r'SortMergeJoin\(skew=true\)|isSkew\s*=\s*true|AQEShuffleRead\s+skewed', final_body)),
        plan_parse_warnings=warnings,
    )


def classify_comparison(method: str, features: dict) -> dict:
    """Fail-closed eligibility for the controlled salting comparison.

    Both initial and final main joins must be sort-merge. AQE methods must have
    a finalized adaptive plan; ordinary must have a nonadaptive plan. The
    default-planner run is always contextual and excluded, even if it happens
    to use a sort-merge join. Eligibility concerns strategy only: callers must
    separately require matching configuration, correct results, and valid runs.
    """
    reason = None
    if method == 'aqe_default':
        reason = 'default_planner_reference'
    elif method not in {'ordinary', 'aqe', 'fixed', 'adaptive'}:
        reason = 'unknown_method'
    elif features.get('plan_parse_warnings'):
        reason = 'unknown_or_ambiguous_plan'
    elif features.get('initial_join_strategy') != 'sort_merge':
        reason = 'initial_main_join_not_sort_merge'
    elif features.get('final_join_strategy') != 'sort_merge':
        reason = 'final_main_join_not_sort_merge'
    elif method == 'ordinary' and features.get('final_plan_is_adaptive') is not False:
        reason = 'ordinary_plan_unexpectedly_adaptive'
    elif method != 'ordinary' and features.get('final_plan_is_adaptive') is not True:
        reason = 'adaptive_final_plan_missing'
    elif method != 'ordinary' and features.get('final_plan_is_final') is not True:
        reason = 'adaptive_plan_not_final'
    return dict(comparison_eligible=reason is None, comparison_exclusion_reason=reason)
