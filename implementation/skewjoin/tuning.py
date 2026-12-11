"""Predeclared AQE candidates, validation-only selection, and isolated settings."""
from __future__ import annotations

import math
import statistics

PREFIX = 'spark.sql.'
AQE_KEYS = [PREFIX+k for k in (
    'adaptive.enabled', 'adaptive.skewJoin.enabled',
    'adaptive.skewJoin.skewedPartitionFactor',
    'adaptive.skewJoin.skewedPartitionThresholdInBytes',
    'adaptive.advisoryPartitionSizeInBytes',
    'adaptive.coalescePartitions.enabled',
    'adaptive.coalescePartitions.parallelismFirst',
    'adaptive.coalescePartitions.minPartitionSize',
    'adaptive.forceOptimizeSkewedJoin',
    'adaptive.maxShuffledHashJoinLocalMapThreshold',
    'autoBroadcastJoinThreshold', 'adaptive.autoBroadcastJoinThreshold',
)]


def candidate_profiles(defaults):
    """Six declared profiles; defaults plus two laptop-scale size regimes.

    The search is deliberately bounded, not a globally optimal tuning claim.
    The same selected profile applies to all AQE-enabled controlled methods.
    """
    common={k:defaults[k] for k in AQE_KEYS}
    common.update({PREFIX+'adaptive.enabled':'true',
                   PREFIX+'adaptive.skewJoin.enabled':'true',
                   PREFIX+'adaptive.forceOptimizeSkewedJoin':'false',
                   PREFIX+'adaptive.maxShuffledHashJoinLocalMapThreshold':'0',
                   PREFIX+'autoBroadcastJoinThreshold':'-1',
                   PREFIX+'adaptive.autoBroadcastJoinThreshold':'-1'})
    profiles=[]
    for name,threshold,advisory,factor in [
        ('defaults',None,None,None),('small',2*2**20,1*2**20,2),
        ('medium',8*2**20,4*2**20,3)]:
        for coalesce in (True,False):
            values=dict(common)
            values[PREFIX+'adaptive.coalescePartitions.enabled']=str(coalesce).lower()
            if threshold is not None:
                values.update({PREFIX+'adaptive.skewJoin.skewedPartitionThresholdInBytes':str(threshold),
                    PREFIX+'adaptive.advisoryPartitionSizeInBytes':str(advisory),
                    PREFIX+'adaptive.skewJoin.skewedPartitionFactor':str(factor),
                    PREFIX+'adaptive.coalescePartitions.parallelismFirst':'false'})
            profiles.append({'name':name+('_coalesce' if coalesce else '_no_coalesce'),
                             'settings':values})
    return profiles


def apply_settings(spark, settings):
    for key,value in settings.items():
        if value is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key,str(value))


def configure_method(spark, method, selected_settings, defaults):
    """Reset all relevant knobs so unrestricted trials cannot contaminate others."""
    if method == 'aqe_default':
        settings={k:defaults[k] for k in AQE_KEYS}
        settings[PREFIX+'adaptive.enabled']='true'
    else:
        settings=dict(selected_settings)
        settings[PREFIX+'adaptive.enabled']=str(method!='ordinary').lower()
    apply_settings(spark,settings)


def select_profile(records, profile_names, distributions, repetitions):
    """Select by equal-weight geometric mean of per-workload median runtimes.

    Warmups are excluded. Every candidate must have the complete expected
    validation grid; strategy failures disqualify that candidate. Test records
    are rejected, so accidental reuse of held-out outcomes fails immediately.
    Ties are resolved by the predeclared profile order.
    """
    if not profile_names or not distributions or repetitions < 1:
        raise ValueError('Selection requires candidates, workloads, and repetitions')
    if any(r.get('phase')!='tuning' for r in records):
        raise ValueError('Only validation/tuning records may select the AQE profile')
    scores=[]
    for name in profile_names:
        medians={};reason=None
        for distribution in distributions:
            rs=[r for r in records if r['profile']==name and r['distribution']==distribution
                and not r['warmup']]
            if len(rs)!=repetitions or {r['repetition'] for r in rs}!=set(range(repetitions)):
                raise ValueError(f'Incomplete or duplicated validation grid: {name}/{distribution}')
            if any(not r['comparison_eligible'] for r in rs):
                reason='validation main join strategy or final-state check failed'
            times=[r['total_seconds'] for r in rs]
            if any(not math.isfinite(v) or v<=0 for v in times):
                raise ValueError('Invalid validation runtime')
            medians[distribution]=statistics.median(times)
        scores.append({'profile':name,'eligible':reason is None,'exclusion_reason':reason,
                       'median_seconds_by_distribution':medians,
                       'geometric_mean_seconds':math.exp(statistics.mean(math.log(v) for v in medians.values()))})
    eligible=[r for r in scores if r['eligible']]
    if not eligible:
        raise ValueError('No candidate has a valid matched-strategy validation grid')
    winner=min(eligible,key=lambda r:r['geometric_mean_seconds'])
    return {'selected_profile':winner['profile'],'scores':scores,
            'criterion':'Lowest equal-weight geometric mean of validation workload median runtimes',
            'tie_break':'Predeclared candidate order; no held-out test timings used'}
