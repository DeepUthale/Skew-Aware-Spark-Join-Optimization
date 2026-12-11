"""Predeclared local final evaluation: tuning, held-out scale, and sensitivity.

Run phases in separate Python processes, sequentially. No test outcomes select
parameters. Every output directory is immutable evidence for one application.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import itertools
import json
import math
from pathlib import Path
import random
import statistics
import time

from .benchmark import consume_all_columns
from .tuning import AQE_KEYS, candidate_profiles, configure_method
from .plans import analyze_join_plans, classify_comparison

DISTRIBUTIONS = ['uniform', 'single_hot', 'finite_zipf']
METHODS = ['ordinary', 'aqe', 'fixed', 'adaptive', 'aqe_default']


def save(path, value):
    path = Path(path)
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False, default=str) + '\n')
    temporary.replace(path)


def source_hashes():
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(Path(__file__).resolve().parent.glob('*.py'))}


def select_candidate(records, candidates, cases, repetitions, phase):
    """Equal-weight geometric mean of case medians, validation records only."""
    if phase not in ('aqe_tuning', 'fixed_tuning') or any(r['phase'] != phase for r in records):
        raise ValueError('Selection accepts only its declared validation phase')
    scores = []
    for name in candidates:
        medians = {}
        eligible = True
        for case in cases:
            rs = [r for r in records if r['candidate'] == name and r['case_id'] == case and not r['warmup']]
            if len(rs) != repetitions or {r['repetition'] for r in rs} != set(range(repetitions)):
                raise ValueError(f'Incomplete or duplicated tuning case: {name}/{case}')
            if any(not r['comparison_eligible'] for r in rs):
                eligible = False
            values = [r['total_seconds'] for r in rs]
            if any(not math.isfinite(v) or v <= 0 for v in values):
                raise ValueError('Invalid runtime')
            medians[case] = statistics.median(values)
        scores.append(dict(candidate=name, eligible=eligible, medians=medians,
            geometric_mean_seconds=math.exp(statistics.mean(math.log(v) for v in medians.values()))))
    allowed = [r for r in scores if r['eligible']]
    if not allowed:
        raise ValueError('No complete eligible validation candidate')
    return dict(selected_candidate=min(allowed, key=lambda r:r['geometric_mean_seconds'])['candidate'],
                scores=scores, criterion='Equal-weight geometric mean of validation case medians; declared-order tie break')


def summarize(records):
    """Case identity includes every dataset, resource and parameter dimension."""
    result = []
    groups = {}
    for r in records:
        if not r['warmup']:
            groups.setdefault((r['case_id'], r['candidate']), []).append(r)
    for (case, candidate), rows in groups.items():
        used = rows if rows[0]['method'] == 'aqe_default' else [r for r in rows if r['comparison_eligible']]
        item = {k: rows[0][k] for k in ('phase', 'distribution', 'rows', 'data_seed', 'cores',
                'heap_gb', 'partitions', 'sample_fraction', 'target_rows', 'max_splits', 'replica_budget',
                'fixed_factor', 'method', 'case_id', 'candidate')}
        item.update(measured_repetitions=len(rows), eligible_repetitions=sum(r['comparison_eligible'] for r in rows),
            comparison_group='reference_only' if rows[0]['method'] == 'aqe_default' else 'matched_sort_merge',
            median_seconds=statistics.median(r['total_seconds'] for r in used) if used else None,
            min_seconds=min((r['total_seconds'] for r in used), default=None),
            max_seconds=max((r['total_seconds'] for r in used), default=None),
            median_sampling_seconds=statistics.median(r['sampling_seconds'] for r in used) if used else None,
            skew_split_trials=sum(r['skew_join_split'] for r in used),
            broadcast_transitions=sorted(set(r['broadcast_transition'] for r in rows)))
        for field in ('sampled_peak_used_bytes', 'max_heap_bytes', 'sample_count'):
            values = [r['heap'][field] for r in used if r['heap'][field] is not None]
            item['median_heap_' + field] = statistics.median(values) if values else None
        for field in ('shuffle_read_bytes','shuffle_write_bytes','disk_bytes_spilled','memory_bytes_spilled',
                      'peak_execution_memory_bytes','task_duration_ms_max','task_duration_ms_p50',
                      'task_duration_max_to_median'):
            values = [r['metrics'].get(field) for r in used if r['metrics'].get(field) is not None]
            item['median_' + field] = statistics.median(values) if values else None
        result.append(item)
    return result


def paired_comparisons(records):
    results = []
    for case in dict.fromkeys(r['case_id'] for r in records):
        rows = [r for r in records if r['case_id'] == case and not r['warmup']]
        baseline = {r['repetition']: r for r in rows if r['method'] == 'aqe'}
        for method in ('fixed', 'adaptive'):
            candidates = [r for r in rows if r['method'] == method]
            if not candidates:
                continue
            pairs = []
            for r in candidates:
                b = baseline.get(r['repetition'])
                if b and b['comparison_eligible'] and r['comparison_eligible'] and all(
                        b[k] == r[k] for k in ('effective_sql','data_seed','rows','cores','heap_gb','partitions')):
                    pairs.append((b, r))
            meta = {k: candidates[0][k] for k in ('phase','distribution','rows','data_seed','cores','heap_gb',
                    'sample_fraction','target_rows','max_splits','replica_budget','fixed_factor')}
            bm = statistics.median(b['total_seconds'] for b,r in pairs) if pairs else None
            sm = statistics.median(r['total_seconds'] for b,r in pairs) if pairs else None
            results.append(dict(**meta,case_id=case,method=method,paired_repetitions=len(pairs),
                excluded_repetitions=len(candidates)-len(pairs),aqe_median_seconds=bm,salted_median_seconds=sm,
                aqe_over_salted_speedup=bm/sm if pairs else None,
                pair_speedups=[b['total_seconds']/r['total_seconds'] for b,r in pairs]))
    return results


def configuration(args):
    smoke = args.smoke
    return dict(phase=args.phase, cores=args.cores, heap_gb=args.heap_gb, partitions=16 if not smoke else 4,
        input_partitions=16 if not smoke else 4, scan_partition_bytes=4*2**20,
        keys=5000 if not smoke else 200, sizes=[250000,1000000,3000000] if not smoke else [20000],
        validation_rows=1000000 if not smoke else 20000,
        validation_seeds=[1729,2718] if not smoke else [1729],
        test_seeds=[42,314,2026] if not smoke else [42],
        distributions=DISTRIBUTIONS if not smoke else ['single_hot'],
        repetitions=3 if not smoke else 1, tuning_repetitions=3 if not smoke else 1,
        fixed_factors=[1,2,4,8], sample_fraction=.1, target_fraction=.1,
        max_splits=8, replica_budget=32, hot_fraction=.4, heap_interval_seconds=.05,
        smoke=smoke)


class Study:
    def __init__(self, args):
        from .runtime import create_spark, environment_record
        from .heap_monitor import HeapMonitor
        self.args, self.cfg = args, configuration(args)
        self.out = args.output.resolve()
        if self.out.exists():
            raise ValueError('Use a fresh output directory')
        self.out.mkdir(parents=True)
        for name in ('plans','allocations'):
            (self.out/name).mkdir()
        self.started = datetime.now(timezone.utc).isoformat()
        save(self.out/'config.json', {**self.cfg, 'cli':vars(args)})
        save(self.out/'source_hashes.json', source_hashes())
        self.spark = create_spark(name='SkewJoinFinalStudy', cores=args.cores,
            partitions=self.cfg['partitions'], event_dir=self.out/'event_logs', driver_memory=f'{args.heap_gb}g')
        self.spark.conf.set('spark.sql.files.maxPartitionBytes',str(self.cfg['scan_partition_bytes']))
        self.sql_keys = AQE_KEYS + ['spark.sql.shuffle.partitions','spark.sql.files.maxPartitionBytes']
        self.defaults = {k:self.spark.conf.get(k) for k in self.sql_keys}
        self.profiles = candidate_profiles(self.defaults)
        self.monitor = HeapMonitor.from_spark(self.spark, interval_seconds=self.cfg['heap_interval_seconds'])
        actual_max = int(self.spark.sparkContext._jvm.java.lang.management.ManagementFactory
                         .getMemoryMXBean().getHeapMemoryUsage().getMax())
        if abs(actual_max - args.heap_gb*2**30) > .05*args.heap_gb*2**30:
            raise AssertionError('Actual JVM heap cap does not match the requested fresh-process configuration')
        save(self.out/'environment.json', {**environment_record(self.spark), 'observed_max_heap_bytes':actual_max})
        save(self.out/'protocol.json', dict(started_utc=self.started, config=self.cfg, aqe_profiles=self.profiles,
            aqe_selection='Six profiles, two validation seeds, three distributions at 1M; no held-out outcomes',
            fixed_selection='Factors 1/2/4/8 on the same selected AQE settings and validation cases',
            frozen='Both global selections frozen before generating any held-out dataset',
            target='Main/resource target is 10% of row count; 100K at 1M. Parameter cases explicitly override it',
            timing='Sampling, allocation, planning, join, hash/count consumption and plan capture included; generation, warmups, exact checks excluded',
            monitoring='50ms MemoryMXBean sampling on all methods; sampled whole local JVM, not exact peak or isolated executor heap',
            fairness='Identical AQE configuration and main sort-merge strategy; matched sample seeds for salting methods; randomized trial order',
            reference='Unrestricted aqe_default is always reference-only; broadcast and unknown main joins excluded',
            sensitivity='Predeclared one-factor-at-a-time diagnostics; outcomes do not retune the primary policy',
            scope='Single machine; execution threads are not nodes. OS caches and JVM state persist within each application',
            uncertainty='Three timing repetitions per seed; three independent primary dataset seeds; descriptive ranges, no general cluster claim'))
        self.records, self.audits, self.checks = [], {}, []
        self.selected = None

    def clear(self):
        for p in ('spark.jobGroup.id','spark.job.description','spark.job.interruptOnCancel'):
            self.spark.sparkContext.setLocalProperty(p,None)

    def inputs(self, rows, seed, distribution, validation=False):
        from pyspark.sql import functions as F
        from .data import generate_dataset, summarize_dataset
        from .joins import validate_dimension
        self.clear()
        ident = f'n{rows}_seed{seed}_{distribution}'
        root = self.args.input_root.resolve() if self.args.input_root else self.out
        folder = root/'input'/ident
        if not folder.exists():
            print('Generating '+ident,flush=True)
            orders, customers = generate_dataset(self.spark,rows=rows,key_count=self.cfg['keys'],
                distribution=distribution,seed=seed,partitions=self.cfg['input_partitions'])
            orders.repartition(self.cfg['input_partitions'],F.col('order_id')).write.parquet(str(folder/'orders'))
            customers.write.parquet(str(folder/'customers'))
        orders=self.spark.read.parquet(str(folder/'orders')); customers=self.spark.read.parquet(str(folder/'customers'))
        if ident not in self.audits:
            validate_dimension(customers)
            audit=summarize_dataset(orders)
            if audit['rows'] != rows:
                raise AssertionError('Wrong row count in reused input')
            self.audits[ident]=dict(**audit,seed=seed,distribution=distribution,input_path=str(folder),
                order_scan_partitions=orders.rdd.getNumPartitions(),customer_scan_partitions=customers.rdd.getNumPartitions())
            save(self.out/'dataset_audits.json',self.audits)
        return orders, customers

    def case(self, phase, rows, seed, distribution, **overrides):
        data = dict(phase=phase,rows=rows,data_seed=seed,distribution=distribution,cores=self.args.cores,
                    heap_gb=self.args.heap_gb,partitions=self.cfg['partitions'],sample_fraction=.1,
                    target_rows=rows*.1,max_splits=8,replica_budget=32)
        data.update(overrides)
        label = '_'.join(str(data[k]) for k in ('phase','rows','data_seed','distribution','cores','heap_gb',
                       'partitions','sample_fraction','target_rows','max_splits','replica_budget'))
        return dict(**data,case_id=label)

    def trial(self, data, case, method, repetition, profile, fixed_factor, candidate=None):
        from .profiling import sample_frequencies
        from .policy import allocate_splits, fixed_splits
        from .joins import ordinary_join,salted_join
        orders,customers=data
        candidate=candidate or method
        group=case['case_id']+'__'+candidate+'__'+str(repetition)
        configure_method(self.spark,method,profile['settings'],self.defaults)
        effective={k:self.spark.conf.get(k) for k in self.sql_keys}
        self.spark.sparkContext.setJobGroup(group,group)
        sample_seed=case['data_seed']+max(repetition,0)*97
        splits={}; hot={}; sampling_seconds=allocation_seconds=0.; sampled_rows=None
        self.monitor.start()
        start=time.perf_counter()
        try:
            if method in ('fixed','adaptive'):
                prof=sample_frequencies(orders,case['sample_fraction'],sample_seed,case['target_rows'])
                sample_end=time.perf_counter();sampling_seconds=sample_end-start
                hot=prof.hot_estimates;sampled_rows=prof.sample_rows
                splits=(fixed_splits(hot,fixed_factor) if method=='fixed' else allocate_splits(
                    hot,case['target_rows'],case['max_splits'],case['replica_budget']))
                allocation_seconds=time.perf_counter()-sample_end
                joined=salted_join(orders,customers,splits,force_merge=True)
            else:
                joined=ordinary_join(orders,customers,force_merge=method!='aqe_default')
            digest,initial,final=consume_all_columns(joined)
            elapsed=time.perf_counter()-start
        finally:
            heap=self.monitor.stop();self.clear()
        if heap['status']!='complete' or heap['sample_count']<2:
            raise AssertionError('Incomplete JVM heap observation')
        features=analyze_join_plans(initial,final);eligibility=classify_comparison(method,features)
        expected={**profile['settings'],'spark.sql.adaptive.enabled':str(method!='ordinary').lower()}
        config_matches=(all(effective[k]==v for k,v in expected.items()) if method!='aqe_default' else None)
        if config_matches is False:
            eligibility.update(comparison_eligible=False,comparison_exclusion_reason='configuration_mismatch')
        if digest['output_rows']!=case['rows']:
            raise AssertionError('Output count mismatch')
        for suffix,plan in [('initial',initial),('final',final)]:
            (self.out/'plans'/f'{group}.{suffix}.txt').write_text(plan)
        save(self.out/'allocations'/f'{group}.json',dict(splits=splits,hot_estimates=hot))
        r=dict(**case,method=method,candidate=candidate,profile=profile['name'],fixed_factor=fixed_factor,
            repetition=repetition,warmup=repetition==-1,job_group=group,sample_seed=sample_seed,
            total_seconds=elapsed,sampling_seconds=sampling_seconds,allocation_seconds=allocation_seconds,
            remaining_execution_seconds=elapsed-sampling_seconds-allocation_seconds,
            sampled_rows=sampled_rows,detected_hot_keys=len(hot),salted_keys=sum(v>1 for v in splits.values()),
            extra_customer_rows=sum(v-1 for v in splits.values()),max_fanout=max(splits.values(),default=1),
            effective_sql=effective,configuration_matches_profile=config_matches,
            heap=heap,**features,**eligibility,**digest)
        self.records.append(r)
        with (self.out/'runs.partial.jsonl').open('a') as f:
            f.write(json.dumps(r,allow_nan=False)+'\n')
        print(f"{len(self.records):4} {case['phase']:12} {case['rows']:7} seed{case['data_seed']:<4} "
              f"{case['distribution']:11} {candidate:22} rep{repetition:2} {elapsed:.3f}s "
              f"{features['final_join_strategy']} eligible={eligibility['comparison_eligible']}",flush=True)
        return r

    def exact_checks(self, data, case, records, profile):
        from .joins import ordinary_join,salted_join
        configure_method(self.spark,'aqe',profile['settings'],self.defaults)
        reference=ordinary_join(*data,force_merge=True)
        for method in ('fixed','adaptive'):
            selected=next((r for r in records if r['method']==method and r['repetition']==0),None)
            if selected is None:
                continue
            saved=json.loads((self.out/'allocations'/f"{selected['job_group']}.json").read_text())
            splits={int(k):v for k,v in saved['splits'].items()}
            joined=salted_join(*data,splits,force_merge=True)
            equal=reference.exceptAll(joined).limit(1).count()==0 and joined.exceptAll(reference).limit(1).count()==0
            self.checks.append(dict(case_id=case['case_id'],method=method,exact_multiset_equal=equal,repetition=0))
            save(self.out/'correctness.json',self.checks)
            if not equal:
                raise AssertionError('Exact multiset equality failed')

    def block(self, case, methods, profile, factor, exact=True):
        data=self.inputs(case['rows'],case['data_seed'],case['distribution'])
        records=[];digest=None
        for rep in range(-1,self.cfg['repetitions']):
            order=list(methods)
            random.Random(case['data_seed']+rep*719+sum(map(ord,case['case_id']))).shuffle(order)
            for method in order:
                r=self.trial(data,case,method,rep,profile,factor)
                current=(r['output_rows'],r['checksum'])
                if digest is None: digest=current
                if current!=digest:raise AssertionError('Output fingerprint mismatch')
                records.append(r)
        if exact:self.exact_checks(data,case,records,profile)

    def tune(self):
        cases=[];records=[]
        for seed,dist in itertools.product(self.cfg['validation_seeds'],self.cfg['distributions']):
            case=self.case('aqe_tuning',self.cfg['validation_rows'],seed,dist);cases.append(case['case_id'])
            data=self.inputs(case['rows'],seed,dist,True);digest=None
            for rep in range(-1,self.cfg['tuning_repetitions']):
                order=list(self.profiles)
                random.Random(seed+719*rep+sum(map(ord,dist))).shuffle(order)
                for prof in order:
                    r=self.trial(data,case,'aqe',rep,prof,4,candidate=prof['name']);records.append(r)
                    current=(r['output_rows'],r['checksum'])
                    if digest is None:digest=current
                    if current!=digest:raise AssertionError('Tuning output mismatch')
        aqe=select_candidate(records,[p['name'] for p in self.profiles],cases,self.cfg['tuning_repetitions'],'aqe_tuning')
        chosen=next(p for p in self.profiles if p['name']==aqe['selected_candidate'])
        save(self.out/'aqe_selection.json',dict(**aqe,selected_settings=chosen['settings']))
        print('AQE validation winner: '+chosen['name'],flush=True)
        cases=[];records=[]
        for seed,dist in itertools.product(self.cfg['validation_seeds'],self.cfg['distributions']):
            case=self.case('fixed_tuning',self.cfg['validation_rows'],seed,dist);cases.append(case['case_id'])
            data=self.inputs(case['rows'],seed,dist,True);digest=None
            for rep in range(-1,self.cfg['tuning_repetitions']):
                factors=list(self.cfg['fixed_factors'])
                random.Random(seed+719*rep+sum(map(ord,dist))).shuffle(factors)
                for factor in factors:
                    r=self.trial(data,case,'fixed',rep,chosen,factor,candidate='fixed_'+str(factor));records.append(r)
                    current=(r['output_rows'],r['checksum'])
                    if digest is None:digest=current
                    if current!=digest:raise AssertionError('Fixed tuning output mismatch')
        fixed=select_candidate(records,['fixed_'+str(f) for f in self.cfg['fixed_factors']],cases,
                               self.cfg['tuning_repetitions'],'fixed_tuning')
        factor=int(fixed['selected_candidate'].split('_')[1])
        self.selected=dict(aqe=aqe,fixed=fixed,selected_profile=chosen['name'],selected_settings=chosen['settings'],
            fixed_factor=factor,frozen_at_utc=datetime.now(timezone.utc).isoformat(),validation_seeds=self.cfg['validation_seeds'],
            test_seeds=self.cfg['test_seeds'],scope='Two sequential bounded validation searches, not a joint/global optimum')
        save(self.out/'selection.json',self.selected)
        print('FROZEN fixed factor: '+str(factor),flush=True)
        return chosen,factor

    def execute(self):
        if self.args.phase=='main':
            chosen,factor=self.tune()
            for rows,seed,dist in itertools.product(self.cfg['sizes'],self.cfg['test_seeds'],self.cfg['distributions']):
                self.block(self.case('primary',rows,seed,dist),METHODS,chosen,factor)
        else:
            if not self.args.selection:
                raise ValueError('Sensitivity phase requires a frozen selection.json')
            self.selected=json.loads(self.args.selection.read_text())
            save(self.out/'selection.json',self.selected)
            chosen=dict(name=self.selected['selected_profile'],settings=self.selected['selected_settings'])
            factor=self.selected['fixed_factor']
            if self.args.phase=='parameters':
                n=self.cfg['validation_rows']
                for seed,dist,p in itertools.product(self.cfg['test_seeds'][:2],self.cfg['distributions'],[.01,.05,.1]):
                    self.block(self.case('sampling_rate',n,seed,dist,sample_fraction=p),['aqe','fixed','adaptive'],chosen,factor)
                # OAT includes the common baseline once, keeping all other knobs fixed.
                variants=[{}, {'target_rows':n*.05}, {'target_rows':n*.2}, {'max_splits':2},
                          {'max_splits':4}, {'replica_budget':0}, {'replica_budget':4}]
                for dist in [d for d in self.cfg['distributions'] if d!='uniform']:
                    for variant in variants:
                        self.block(self.case('policy_oat',n,42,dist,**variant),['aqe','adaptive'],chosen,factor)
            else:
                n=max(self.cfg['sizes'])
                for dist in [d for d in self.cfg['distributions'] if d!='uniform']:
                    self.block(self.case('resource',n,42,dist),METHODS,chosen,factor)

    def finish(self):
        from .metrics import parse_event_logs
        self.clear();self.spark.stop()
        metrics=parse_event_logs(self.out/'event_logs')
        for r in self.records:
            r['metrics']=metrics.get(r['job_group'],{})
            if not r['metrics'].get('successful_task_count'):
                raise AssertionError('Missing task metrics')
            if r['metrics'].get('failed_task_attempt_count') or r['metrics'].get('failed_job_count'):
                raise AssertionError('Failed Spark work in measured evidence')
        save(self.out/'runs.json',self.records)
        save(self.out/'event_metrics.json',metrics)
        summary=summarize(self.records)
        save(self.out/'summary.json',summary)
        pairs=paired_comparisons([r for r in self.records if r['phase'] not in ('aqe_tuning','fixed_tuning')])
        save(self.out/'paired_comparisons.json',pairs)
        flat=[]
        for r in self.records:
            row={k:v for k,v in r.items() if not isinstance(v,(list,dict))}
            row.update({'heap_'+k:v for k,v in r['heap'].items() if not isinstance(v,(list,dict))})
            row.update({k:v for k,v in r['metrics'].items() if not isinstance(v,(list,dict))})
            flat.append(row)
        for name,rows in [('runs',flat),('summary',summary),('paired_comparisons',pairs)]:
            if rows:
                with (self.out/f'{name}.csv').open('w',newline='') as f:
                    writer=csv.DictWriter(f,fieldnames=sorted(set().union(*(r.keys() for r in rows))))
                    writer.writeheader();writer.writerows(rows)
        measured=[r for r in self.records if not r['warmup']]
        controlled=[r for r in measured if r['method']!='aqe_default']
        c=self.cfg
        if self.args.phase=='main':
            tuning_cases=len(c['validation_seeds'])*len(c['distributions'])
            test_cases=len(c['sizes'])*len(c['test_seeds'])*len(c['distributions'])
            expected_executions=tuning_cases*(len(self.profiles)+len(c['fixed_factors']))*(c['tuning_repetitions']+1)+test_cases*len(METHODS)*(c['repetitions']+1)
            expected_checks=test_cases*2
        elif self.args.phase=='parameters':
            sampling_cases=len(c['test_seeds'][:2])*len(c['distributions'])*3
            policy_cases=sum(d!='uniform' for d in c['distributions'])*7
            expected_executions=(sampling_cases*3+policy_cases*2)*(c['repetitions']+1)
            expected_checks=sampling_cases*2+policy_cases
        else:
            resource_cases=sum(d!='uniform' for d in c['distributions'])
            expected_executions=resource_cases*len(METHODS)*(c['repetitions']+1)
            expected_checks=resource_cases*2
        if len(self.records)!=expected_executions or len(self.checks)!=expected_checks:
            raise AssertionError('Incomplete declared experiment matrix')
        if len({r['job_group'] for r in self.records})!=len(self.records):
            raise AssertionError('Duplicated trial identity')
        hashes_unchanged=source_hashes()==json.loads((self.out/'source_hashes.json').read_text())
        if not hashes_unchanged:
            raise AssertionError('Source changed during experiment; cannot certify completion')
        if any(not r['comparison_eligible'] for r in controlled):
            raise AssertionError('One or more controlled comparisons failed strategy/configuration guards')
        if any(p['excluded_repetitions'] for p in pairs):
            raise AssertionError('One or more paired comparisons are incomplete')
        # Deterministic same sampling and hot-key estimates for the two methods.
        for r in measured:
            if r['method']!='adaptive':continue
            fixed=next((f for f in measured if f['case_id']==r['case_id'] and f['method']=='fixed'
                        and f['repetition']==r['repetition']),None)
            if fixed:
                a=json.loads((self.out/'allocations'/f"{r['job_group']}.json").read_text())
                b=json.loads((self.out/'allocations'/f"{fixed['job_group']}.json").read_text())
                if a['hot_estimates']!=b['hot_estimates']:raise AssertionError('Salting methods used different sampled hot keys')
        save(self.out/'verification.json',dict(passed=True,total_executions=len(self.records),measured=len(measured),
            controlled_measured=len(controlled),broadcast_references=sum(r['main_join_broadcast'] for r in measured if r['method']=='aqe_default'),
            exact_multiset_checks=len(self.checks),all_exact_checks_passed=all(r['exact_multiset_equal'] for r in self.checks),
            paired_comparisons=len(pairs),all_heap_observations_complete=all(r['heap']['status']=='complete' for r in self.records),
            same_sampled_hot_keys=True,source_hashes_unchanged=hashes_unchanged,
            expected_executions=expected_executions,expected_exact_checks=expected_checks))
        save(self.out/'completion.json',dict(status='complete',phase=self.args.phase,started_utc=self.started,
            finished_utc=datetime.now(timezone.utc).isoformat(),total_executions=len(self.records)))
        print('COMPLETE '+str(self.out),flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--phase',choices=['main','parameters','resource'],default='main')
    p.add_argument('--selection',type=Path)
    p.add_argument('--input-root',type=Path)
    p.add_argument('--cores',type=int,default=2)
    p.add_argument('--heap-gb',type=int,choices=[1,2],default=2)
    p.add_argument('--smoke',action='store_true')
    args=p.parse_args()
    if args.cores<1:p.error('cores must be positive')
    if args.phase=='main' and (args.selection or args.input_root):p.error('Main study must tune and generate its own inputs')
    study=Study(args)
    try:
        study.execute()
        study.finish()
    except BaseException:
        study.clear();study.spark.stop()
        raise


if __name__=='__main__':main()
