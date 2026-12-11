"""Validation-tuned AQE and held-out salting comparisons with strategy guards."""
from __future__ import annotations
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import random
import statistics
import time
from skewjoin.runtime import create_spark, environment_record
from skewjoin.tuning import AQE_KEYS, apply_settings, candidate_profiles, configure_method, select_profile
from skewjoin.plans import analyze_join_plans, classify_comparison

METHODS = ('ordinary', 'aqe', 'fixed', 'adaptive', 'aqe_default')

def paired_comparisons(records):
    """Effect estimates only for matching, eligible AQE/salting repetitions."""
    result=[]
    for distribution in dict.fromkeys(r['distribution'] for r in records):
        for method in ('fixed','adaptive'):
            baseline={r['repetition']:r for r in records if r['distribution']==distribution
                      and r['method']=='aqe' and not r['warmup']}
            candidates=[r for r in records if r['distribution']==distribution and r['method']==method and not r['warmup']]
            pairs=[];excluded=[]
            for r in candidates:
                b=baseline.get(r['repetition'])
                if (b is None or not b['comparison_eligible'] or not r['comparison_eligible']
                    or b['effective_sql']!=r['effective_sql'] or b['data_seed']!=r['data_seed']):
                    excluded.append(r['repetition']);continue
                pairs.append((b,r))
            aqe=statistics.median(b['total_seconds'] for b,r in pairs) if pairs else None
            salted=statistics.median(r['total_seconds'] for b,r in pairs) if pairs else None
            result.append(dict(distribution=distribution,method=method,paired_repetitions=len(pairs),
                excluded_repetitions=excluded,aqe_median_seconds=aqe,salted_median_seconds=salted,
                aqe_over_salted_speedup=aqe/salted if pairs else None))
    return result

def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, default=str)+'\n')

def consume_all_columns(df):
    """Materialize all columns and record pre-action and final plans inside timing."""
    from pyspark.sql import functions as F
    action=df.agg(F.count('*').alias('output_rows'),
                  F.sum(F.xxhash64(*df.columns).cast('decimal(38,0)')).alias('checksum'))
    initial=action._jdf.queryExecution().executedPlan().toString()
    row=action.collect()[0]
    final=action._jdf.queryExecution().executedPlan().toString()
    return {'output_rows':row['output_rows'],'checksum':str(row['checksum'])},initial,final

def summarize_records(records):
    """Separate eligible controlled comparisons from excluded reference diagnostics."""
    summaries=[]
    for distribution in dict.fromkeys(r['distribution'] for r in records):
        for method in METHODS:
            all_rows=[r for r in records if not r['warmup'] and r['distribution']==distribution and r['method']==method]
            eligible=[r for r in all_rows if r['comparison_eligible']]
            used=all_rows if method=='aqe_default' else eligible
            values=[r['total_seconds'] for r in used]
            summaries.append(dict(distribution=distribution,method=method,
                comparison_group='reference_only' if method=='aqe_default' else 'matched_sort_merge',
                total_repetitions=len(all_rows),eligible_repetitions=len(eligible),
                excluded_repetitions=len(all_rows)-len(eligible),
                median_seconds=statistics.median(values) if values else None,
                min_seconds=min(values) if values else None,max_seconds=max(values) if values else None,
                stdev_seconds=statistics.stdev(values) if len(values)>1 else None,
                median_profile_seconds=statistics.median(r['sampling_seconds'] for r in used) if used else None,
                any_aqe_skew_split=any(r['skew_join_split'] for r in used),
                initial_strategies=sorted(set(r['initial_join_strategy'] for r in all_rows)),
                final_strategies=sorted(set(r['final_join_strategy'] for r in all_rows)),
                broadcast_transitions=sorted(set(r['broadcast_transition'] for r in all_rows))))
    return summaries

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    for name,default in [('rows',1000000),('keys',5000),('repetitions',5),('tuning-repetitions',5),
                         ('cores',2),('partitions',16),('input-partitions',16),('scan-partition-bytes',4*2**20),
                         ('max-splits',8),('replica-budget',32),('fixed-factor',4),('seed',42),('validation-seed',1729)]:
        parser.add_argument('--'+name,type=int,default=default)
    for name,default in [('sample-fraction',.1),('hot-fraction',.4),('target-rows',100000)]:
        parser.add_argument('--'+name,type=float,default=default)
    parser.add_argument('--distributions',nargs='+',default=['uniform','single_hot','finite_zipf'],
                        choices=['uniform','single_hot','finite_zipf'])
    args=parser.parse_args()
    if any(v<1 for v in (args.rows,args.repetitions,args.tuning_repetitions,args.cores,args.partitions,
                         args.input_partitions,args.scan_partition_bytes)) or args.keys<2:
        parser.error('Positive sizes, repetitions and parallelism, and at least two keys are required.')
    if args.seed==args.validation_seed:parser.error('Validation and test seeds must differ.')
    if len(args.distributions)!=len(set(args.distributions)):parser.error('List each distribution once.')
    out=args.output.resolve()
    if out.exists():parser.error('Choose a fresh output directory to preserve evidence.')
    out.mkdir(parents=True)
    for folder in ('plans','allocations'):(out/folder).mkdir()
    write_json(out/'config.json',vars(args))
    code=Path(__file__).resolve().parent
    write_json(out/'source_hashes.json',{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(code.glob('*.py'))})
    from pyspark.sql import functions as F
    from skewjoin.data import generate_dataset,summarize_dataset
    from skewjoin.profiling import sample_frequencies
    from skewjoin.policy import allocate_splits,fixed_splits
    from skewjoin.joins import ordinary_join,salted_join,validate_dimension
    from skewjoin.metrics import parse_event_logs
    spark=create_spark(name='SkewJoinTunedComparison',cores=args.cores,partitions=args.partitions,event_dir=out/'event_logs')
    spark.conf.set('spark.sql.files.maxPartitionBytes',str(args.scan_partition_bytes))
    sql_keys=AQE_KEYS+['spark.sql.shuffle.partitions','spark.sql.files.maxPartitionBytes']
    defaults={k:spark.conf.get(k) for k in sql_keys}
    write_json(out/'environment.json',environment_record(spark));write_json(out/'sql_defaults.json',defaults)
    profiles=candidate_profiles(defaults)
    write_json(out/'protocol.json',dict(validation_seed=args.validation_seed,test_seed=args.seed,
        profiles=profiles,validation_distributions=args.distributions,tuning_repetitions=args.tuning_repetitions,
        test_repetitions=args.repetitions,
        selection='Minimum equal-weight geometric mean of per-workload median AQE-only validation runtimes',
        freeze='One winner selected before any test-seed trial; identical settings for AQE/fixed/adaptive',
        exclusions='Broadcast or unknown main joins cannot enter controlled comparisons; reference always excluded',
        scope='Bounded six-profile search, not global optimality; fixed salting factor remains predeclared'))
    tuning_runs=[];test_runs=[];checks=[];audits={}
    started=datetime.now(timezone.utc).isoformat()

    def clear_group():
        for prop in ('spark.jobGroup.id','spark.job.description','spark.job.interruptOnCancel'):
            spark.sparkContext.setLocalProperty(prop,None)

    def input_data(distribution,phase,seed):
        clear_group()
        print(f'Generating {phase}/{distribution}: {args.rows:,} rows; seed {seed}',flush=True)
        orders,customers=generate_dataset(spark,rows=args.rows,key_count=args.keys,distribution=distribution,
            seed=seed,hot_fraction=args.hot_fraction,partitions=args.input_partitions)
        folder=out/'input'/phase/distribution
        # Scatter by order ID before storage. The join reads fresh Parquet and
        # has no preexisting customer-key partition claim or repartition hint.
        orders.repartition(args.input_partitions,F.col('order_id')).write.parquet(str(folder/'orders'))
        customers.write.parquet(str(folder/'customers'))
        orders=spark.read.parquet(str(folder/'orders'));customers=spark.read.parquet(str(folder/'customers'))
        validate_dimension(customers)
        audit=summarize_dataset(orders)
        audit.update(seed=seed,order_scan_partitions=orders.rdd.getNumPartitions(),
                     customer_scan_partitions=customers.rdd.getNumPartitions())
        audits[f'{phase}/{distribution}']=audit;write_json(out/'dataset_audits.json',audits)
        return orders,customers

    def trial(orders,customers,distribution,phase,method,repetition,seed,profile):
        warmup=repetition==-1;name=profile if phase=='tuning' else method
        group=f'{phase}__{distribution}__{name}__'+('warmup' if warmup else str(repetition))
        settings={k:spark.conf.get(k) for k in sql_keys};sample_seed=seed+max(repetition,0)*97
        spark.sparkContext.setJobGroup(group,group)
        start=time.perf_counter();sample_seconds=allocation_seconds=0.;splits={};sample_rows=None;hot_count=0
        if method in ('fixed','adaptive'):
            profile_data=sample_frequencies(orders,args.sample_fraction,sample_seed,args.target_rows)
            after_sample=time.perf_counter();sample_seconds=after_sample-start
            sample_rows=profile_data.sample_rows;hot_count=len(profile_data.hot_estimates)
            splits=(fixed_splits(profile_data.hot_estimates,args.fixed_factor) if method=='fixed' else
                    allocate_splits(profile_data.hot_estimates,args.target_rows,args.max_splits,args.replica_budget))
            allocation_seconds=time.perf_counter()-after_sample
            joined=salted_join(orders,customers,splits,force_merge=True)
        else:joined=ordinary_join(orders,customers,force_merge=method!='aqe_default')
        digest,initial,final=consume_all_columns(joined)
        elapsed=time.perf_counter()-start;clear_group()
        features=analyze_join_plans(initial,final);eligibility=classify_comparison(method,features)
        configuration_matches_profile=None
        if method!='aqe_default':
            expected=dict(next(p['settings'] for p in profiles if p['name']==profile))
            expected['spark.sql.adaptive.enabled']=str(method!='ordinary').lower()
            configuration_matches_profile=all(settings[k]==v for k,v in expected.items())
            if not configuration_matches_profile:
                eligibility.update(comparison_eligible=False,comparison_exclusion_reason='profile_configuration_mismatch')
        if digest['output_rows']!=args.rows:raise AssertionError('Unexpected joined row count')
        (out/'plans'/f'{group}.initial.txt').write_text(initial);(out/'plans'/f'{group}.final.txt').write_text(final)
        write_json(out/'allocations'/f'{group}.json',splits)
        record=dict(phase=phase,distribution=distribution,method=method,profile=profile,repetition=repetition,
            warmup=warmup,job_group=group,data_seed=seed,sample_seed=sample_seed,total_seconds=elapsed,
            sampling_seconds=sample_seconds,allocation_seconds=allocation_seconds,
            remaining_execution_seconds=elapsed-sample_seconds-allocation_seconds,
            sampled_rows=sample_rows,detected_hot_keys=hot_count,salted_keys=sum(v>1 for v in splits.values()),
            extra_customer_rows=sum(v-1 for v in splits.values()),max_fanout=max(splits.values(),default=1),
            effective_sql=settings,configuration_matches_profile=configuration_matches_profile,
            **features,**eligibility,**digest)
        print(f"{phase:6} {distribution:11} {name:22} {'warmup' if warmup else 'trial '+str(repetition+1):7} "
              f"{elapsed:.3f}s {features['initial_join_strategy']}->{features['final_join_strategy']} "
              f"skew_split={features['skew_join_split']} eligible={eligibility['comparison_eligible']}",flush=True)
        return record

    try:
        for distribution in args.distributions:
            orders,customers=input_data(distribution,'tuning',args.validation_seed);digest=None
            for repetition in range(-1,args.tuning_repetitions):
                order=list(profiles)
                random.Random(args.validation_seed+719*repetition+sum(map(ord,distribution))).shuffle(order)
                for profile in order:
                    apply_settings(spark,profile['settings'])
                    r=trial(orders,customers,distribution,'tuning','aqe',repetition,args.validation_seed,profile['name'])
                    result=(r['output_rows'],r['checksum'])
                    if digest is None:digest=result
                    if result!=digest:raise AssertionError('Validation candidate result mismatch')
                    tuning_runs.append(r);write_json(out/'tuning_runs.partial.json',tuning_runs)
        selection=select_profile(tuning_runs,[p['name'] for p in profiles],args.distributions,args.tuning_repetitions)
        chosen=next(p for p in profiles if p['name']==selection['selected_profile'])
        selection.update(selected_settings=chosen['settings'],validation_seed=args.validation_seed,
                         test_seed=args.seed,frozen_at_utc=datetime.now(timezone.utc).isoformat())
        write_json(out/'tuning_selection.json',selection)
        print('Frozen validation winner: '+chosen['name'],flush=True)
        for distribution in args.distributions:
            orders,customers=input_data(distribution,'test',args.seed);digest=None
            for repetition in range(-1,args.repetitions):
                order=list(METHODS)
                random.Random(args.seed+719*repetition+sum(map(ord,distribution))).shuffle(order)
                for method in order:
                    configure_method(spark,method,chosen['settings'],defaults)
                    r=trial(orders,customers,distribution,'test',method,repetition,args.seed,
                            'unrestricted_reference' if method=='aqe_default' else chosen['name'])
                    result=(r['output_rows'],r['checksum'])
                    if digest is None:digest=result
                    if result!=digest:raise AssertionError('Held-out result mismatch')
                    test_runs.append(r);write_json(out/'runs.partial.json',test_runs)
            # All correctness actions follow the timed repetitions for this case.
            configure_method(spark,'aqe',chosen['settings'],defaults)
            reference=ordinary_join(orders,customers,force_merge=True)
            for method in ('fixed','adaptive'):
                first=next(r for r in test_runs if r['distribution']==distribution and r['method']==method and r['repetition']==0)
                split_json=json.loads((out/'allocations'/f"{first['job_group']}.json").read_text())
                joined=salted_join(orders,customers,{int(k):v for k,v in split_json.items()},force_merge=True)
                equal=reference.exceptAll(joined).limit(1).count()==0 and joined.exceptAll(reference).limit(1).count()==0
                checks.append(dict(distribution=distribution,method=method,exact_multiset_equal=equal,checked_repetition=0))
                write_json(out/'correctness.json',checks)
                if not equal:raise AssertionError('Exact multiset equality failed')
    finally:clear_group();spark.stop()
    metrics=parse_event_logs(out/'event_logs');write_json(out/'event_metrics.json',metrics)
    for r in tuning_runs+test_runs:
        r['metrics']=metrics.get(r['job_group'],{})
        if not r['metrics'].get('successful_task_count'):raise AssertionError('Missing metrics: '+r['job_group'])
    write_json(out/'tuning_runs.json',tuning_runs);write_json(out/'runs.json',test_runs)
    for name,records in [('runs',test_runs),('tuning_runs',tuning_runs)]:
        flat=[{**{k:v for k,v in r.items() if not isinstance(v,(list,dict))},
               **{k:v for k,v in r['metrics'].items() if not isinstance(v,(list,dict))}} for r in records]
        with (out/f'{name}.csv').open('w',newline='') as f:
            writer=csv.DictWriter(f,fieldnames=sorted(set().union(*(r.keys() for r in flat))))
            writer.writeheader();writer.writerows(flat)
    write_json(out/'summary.json',dict(started_utc=started,finished_utc=datetime.now(timezone.utc).isoformat(),
        selected_profile=chosen['name'],rows=summarize_records(test_runs),
        paired_comparisons=paired_comparisons(test_runs),limitations=[
        'AQE tuned over six declared profiles on a separate seed, not globally optimized.',
        'Same selected AQE settings, main-join hints and resources for AQE/fixed/adaptive.',
        'Broadcast/unknown main joins and unrestricted reference excluded from salting effectiveness comparisons.',
        'Auxiliary split-lookup broadcasts do not change the main-join classification.',
        'All candidate timings, initial/final plans and effective settings retained, including rejected candidates.',
        'Fixed factor is predeclared, not tuned. Sampling and plan inspection included in elapsed time.',
        'Single-machine local mode; no multi-node network or general speedup claims.',
        'Input generation/scattering, audits, warmups and exact checks are outside measured times.',
        'Spark input caching is off; filesystem caching and JVM warmup still affect results.',
        'Group task statistics mix phases; task peak execution memory is not JVM heap.']))
    print('Complete evidence: '+str(out),flush=True)

if __name__=='__main__':main()
