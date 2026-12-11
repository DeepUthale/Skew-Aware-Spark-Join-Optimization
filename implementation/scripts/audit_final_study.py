#!/usr/bin/env python3
"""Read-only audit of completed final join studies or sampling evidence.

Uses only the standard library and the source-hash-verified physical-plan parser.
No Spark session is started. No evidence file is changed. JSON is printed to
stdout; redirect it to a separate audit artifact if desired. Incomplete evidence
fails closed. Recomputed statistics/selection/event totals do not call the
benchmark's summary, selection, pairing, policy or metrics implementations.

Usage: python scripts/audit_final_study.py results/final_2026-11-30_main
       python scripts/audit_final_study.py results/final_2026-11-30_sampling
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime
import hashlib
import itertools
import json
import math
from pathlib import Path
import statistics
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
METHODS = ('ordinary', 'aqe', 'fixed', 'adaptive', 'aqe_default')
CASE_FIELDS = ('phase', 'rows', 'data_seed', 'distribution', 'cores', 'heap_gb',
               'partitions', 'sample_fraction', 'target_rows', 'max_splits', 'replica_budget')
METRICS = ('executor_run_time_ms', 'shuffle_read_bytes', 'shuffle_write_bytes',
           'memory_bytes_spilled', 'disk_bytes_spilled', 'peak_execution_memory_bytes',
           'task_duration_ms_p50', 'task_duration_ms_p95', 'task_duration_ms_max',
           'task_duration_max_to_median', 'successful_task_count', 'task_duration_sample_count')


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def read(folder, name):
    return json.loads((folder / name).read_text())


def same(actual, expected, where):
    if isinstance(expected, dict):
        require(isinstance(actual, dict) and set(actual) == set(expected), f'{where}: object keys differ')
        for key, value in expected.items():
            same(actual[key], value, f'{where}.{key}')
    elif isinstance(expected, list):
        require(isinstance(actual, list) and len(actual) == len(expected), f'{where}: list size differs')
        for i, value in enumerate(expected):
            same(actual[i], value, f'{where}[{i}]')
    elif isinstance(expected, float):
        require(isinstance(actual, (float, int)) and math.isfinite(actual)
                and math.isclose(actual, expected, rel_tol=1e-10, abs_tol=1e-10), f'{where}: {actual} != {expected}')
    else:
        require(actual == expected, f'{where}: {actual!r} != {expected!r}')


def fields(actual, expected, where):
    for key, value in expected.items():
        require(key in actual, f'{where}: missing {key}')
        same(actual[key], value, f'{where}.{key}')


def source_audit(folder):
    hashes = read(folder, 'source_hashes.json')
    require(hashes and all(Path(name).name == name for name in hashes), 'Invalid source hash manifest')
    for name, expected in hashes.items():
        path = ROOT / 'skewjoin' / name
        require(path.is_file(), f'Missing recorded source module: {name}')
        require(hashlib.sha256(path.read_bytes()).hexdigest() == expected, f'Recorded source changed: {name}')
    return len(hashes)


def timestamp(value):
    return datetime.fromisoformat(value).timestamp() * 1000


def median(values):
    values = list(values)
    return statistics.median(values) if values else None


def percentile(values, p):
    ordered = sorted(values)
    if not ordered:
        return None
    x = (len(ordered)-1)*p
    lo, hi = math.floor(x), math.ceil(x)
    return ordered[lo] + (ordered[hi]-ordered[lo])*(x-lo)


def raw_events(folder, expected_groups, records=None, freeze=None):
    """Independent first-job stage attribution, with strict lifecycle validation."""
    owners = {}; groups = defaultdict(list); starts = set(); ends = set()
    tasks_started = set(); tasks_ended = set(); task_slots = set()
    applications = set(); ended_apps = set(); group_jobs = defaultdict(set)
    first_heldout = None; last_validation = None; ungrouped = 0
    files = [p for p in sorted((folder/'event_logs').iterdir()) if p.is_file() and not p.name.startswith('.')]
    require(files, 'No raw Spark event logs')
    for path in files:
        app = str(path)
        for line_number, line in enumerate(path.open(), 1):
            try:
                e = json.loads(line)
            except json.JSONDecodeError as error:
                raise AssertionError(f'Invalid/partial raw log {path.name}:{line_number}') from error
            kind = e.get('Event')
            if kind == 'SparkListenerApplicationStart':
                app = e.get('App ID') or app
                applications.add(app)
            elif kind == 'SparkListenerApplicationEnd':
                ended_apps.add(app)
            elif kind == 'SparkListenerJobStart':
                job = (app, e['Job ID']); require(job not in starts, 'Duplicate job start'); starts.add(job)
                group = (e.get('Properties') or {}).get('spark.jobGroup.id')
                for sid in e['Stage IDs']:
                    owners.setdefault((app, sid), group)
                if group:
                    group_jobs[group].add(e['Job ID'])
                    if group.startswith(('primary_', 'sampling_rate_', 'policy_oat_', 'resource_')):
                        first_heldout = min(first_heldout or e['Submission Time'], e['Submission Time'])
                    elif group.startswith(('aqe_tuning_', 'fixed_tuning_')):
                        last_validation = max(last_validation or 0, e['Submission Time'])
            elif kind == 'SparkListenerJobEnd':
                job = (app, e['Job ID']); require(job not in ends, 'Duplicate job end'); ends.add(job)
                require(e['Job Result']['Result'] == 'JobSucceeded', f'Failed job: {job}')
            elif kind == 'SparkListenerTaskStart':
                task = (app, e['Task Info']['Task ID'])
                require(task not in tasks_started, 'Duplicate task start'); tasks_started.add(task)
            elif kind == 'SparkListenerTaskEnd':
                info = e['Task Info']; task = (app, info['Task ID'])
                require(task not in tasks_ended, 'Duplicate task end'); tasks_ended.add(task)
                require(e['Task End Reason']['Reason'] == 'Success' and not info.get('Failed')
                        and not info.get('Killed'), f'Unsuccessful task: {task}')
                slot = (app, e['Stage ID'], e.get('Stage Attempt ID', 0), info['Index'])
                require(slot not in task_slots, 'Repeated successful task index in stage attempt'); task_slots.add(slot)
                stage = (app, e['Stage ID']); require(stage in owners, f'Task has no stage owner: {stage}')
                group = owners[stage]
                if group is None:
                    ungrouped += 1
                else:
                    groups[group].append(e)
    require(applications == ended_apps and applications, 'Spark application did not end cleanly')
    require(starts == ends and tasks_started == tasks_ended, 'Unmatched Spark job/task lifecycle')
    require(set(groups) == set(expected_groups), 'Raw task groups differ from expected trial groups')
    if freeze is not None and first_heldout is not None:
        require(freeze <= first_heldout, 'Held-out execution preceded frozen selection')
        require(last_validation is None or last_validation <= freeze, 'Selection frozen before validation finished')
    if records is not None:
        metrics_file = read(folder, 'event_metrics.json')
        require(set(metrics_file) == set(expected_groups), 'Event metric group set differs')
        for record in records:
            group = record['job_group']; tasks = groups[group]
            durations = [e['Task Info']['Finish Time']-e['Task Info']['Launch Time'] for e in tasks]
            require(all(v >= 0 for v in durations), 'Negative task duration')
            raw = dict(executor_run_time_ms=0, shuffle_read_bytes=0, shuffle_write_bytes=0,
                       memory_bytes_spilled=0, disk_bytes_spilled=0, peak_execution_memory_bytes=0)
            for e in tasks:
                tm = e['Task Metrics']; readm = tm.get('Shuffle Read Metrics', {})
                raw['executor_run_time_ms'] += tm['Executor Run Time']
                raw['shuffle_read_bytes'] += readm.get('Local Bytes Read', 0) + readm.get('Remote Bytes Read', 0)
                raw['shuffle_write_bytes'] += tm.get('Shuffle Write Metrics', {}).get('Shuffle Bytes Written', 0)
                raw['memory_bytes_spilled'] += tm['Memory Bytes Spilled']
                raw['disk_bytes_spilled'] += tm['Disk Bytes Spilled']
                raw['peak_execution_memory_bytes'] = max(raw['peak_execution_memory_bytes'], tm['Peak Execution Memory'])
            p50 = median(durations); maximum = max(durations)
            raw.update(successful_task_count=len(tasks), task_duration_sample_count=len(tasks),
                task_duration_ms_p50=p50, task_duration_ms_p95=percentile(durations, .95),
                task_duration_ms_max=maximum, task_duration_max_to_median=maximum/p50 if p50 else None)
            fields(record['metrics'], raw, group+'.metrics')
            same(record['metrics'], metrics_file[group], group+'.event_metrics')
            same(record['metrics']['job_ids'], sorted(group_jobs[group]), group+'.job_ids')
            for name in ('failed_task_attempt_count', 'killed_task_attempt_count', 'unknown_task_end_count',
                         'duplicate_successful_attempt_count', 'duplicate_task_end_event_count',
                         'missing_task_metrics_count', 'missing_task_duration_count', 'failed_job_count'):
                require(record['metrics'][name] == 0, f'{group}: nonzero {name}')
    return dict(applications=len(applications), jobs=len(ends), tasks=len(tasks_ended),
                grouped_tasks=sum(len(v) for v in groups.values()), ungrouped_tasks=ungrouped,
                task_groups=len(groups), all_lifecycles_complete=True)


def case(config, phase, n, seed, distribution, **overrides):
    row = dict(phase=phase, rows=n, data_seed=seed, distribution=distribution,
        cores=config['cores'], heap_gb=config['heap_gb'], partitions=config['partitions'],
        sample_fraction=config['sample_fraction'], target_rows=n*config['target_fraction'],
        max_splits=config['max_splits'], replica_budget=config['replica_budget'])
    row.update(overrides)
    row['case_id'] = '_'.join(str(row[k]) for k in CASE_FIELDS)
    return row


def declared_grid(config, protocol, selection):
    cases = []
    if config['phase'] == 'main':
        for seed, distribution in itertools.product(config['validation_seeds'], config['distributions']):
            row = case(config, 'aqe_tuning', config['validation_rows'], seed, distribution)
            cases.append((row, [(p['name'], 'aqe', 4) for p in protocol['aqe_profiles']], config['tuning_repetitions']))
            row = case(config, 'fixed_tuning', config['validation_rows'], seed, distribution)
            cases.append((row, [('fixed_'+str(f), 'fixed', f) for f in config['fixed_factors']], config['tuning_repetitions']))
        for n, seed, distribution in itertools.product(config['sizes'], config['test_seeds'], config['distributions']):
            cases.append((case(config, 'primary', n, seed, distribution),
                          [(m, m, selection['fixed_factor']) for m in METHODS], config['repetitions']))
    elif config['phase'] == 'parameters':
        n = config['validation_rows']
        for seed, distribution, p in itertools.product(config['test_seeds'][:2], config['distributions'], [.01,.05,.1]):
            cases.append((case(config, 'sampling_rate', n, seed, distribution, sample_fraction=p),
                          [(m,m,selection['fixed_factor']) for m in ('aqe','fixed','adaptive')], config['repetitions']))
        variants = [{}, {'target_rows':n*.05}, {'target_rows':n*.2}, {'max_splits':2},
                    {'max_splits':4}, {'replica_budget':0}, {'replica_budget':4}]
        for distribution in (d for d in config['distributions'] if d != 'uniform'):
            for variant in variants:
                cases.append((case(config, 'policy_oat', n, 42, distribution, **variant),
                              [(m,m,selection['fixed_factor']) for m in ('aqe','adaptive')], config['repetitions']))
    elif config['phase'] == 'resource':
        for distribution in (d for d in config['distributions'] if d != 'uniform'):
            cases.append((case(config, 'resource', max(config['sizes']), 42, distribution),
                          [(m,m,selection['fixed_factor']) for m in METHODS], config['repetitions']))
    else:
        raise AssertionError('Unknown final study phase')
    grid = {}; checks = set()
    for row, candidates, repetitions in cases:
        for candidate, method, factor in candidates:
            for rep in range(-1, repetitions):
                key = (row['case_id'], candidate, rep)
                require(key not in grid, 'Duplicate declared trial')
                grid[key] = dict(**row, candidate=candidate, method=method, fixed_factor=factor,
                                 repetition=rep, warmup=rep == -1)
            if row['phase'] not in ('aqe_tuning','fixed_tuning') and method in ('fixed','adaptive'):
                checks.add((row['case_id'], method))
    return grid, checks


def recompute_selection(records, candidates, phase):
    rows = [r for r in records if r['phase'] == phase and not r['warmup']]
    cases = list(dict.fromkeys(r['case_id'] for r in rows))
    scores = []
    for candidate in candidates:
        medians = {c:median(r['total_seconds'] for r in rows if r['candidate']==candidate and r['case_id']==c)
                   for c in cases}
        require(medians and all(v and v > 0 for v in medians.values()), 'Incomplete selection data')
        eligible = all(r['comparison_eligible'] for r in rows if r['candidate']==candidate)
        scores.append(dict(candidate=candidate,eligible=eligible,medians=medians,
                           geometric_mean_seconds=math.exp(statistics.mean(math.log(v) for v in medians.values()))))
    winner = min((s for s in scores if s['eligible']),key=lambda s:s['geometric_mean_seconds'])['candidate']
    return winner,scores


def audit_heap(record, config):
    h = record['heap']; samples = h['samples']; label = record['job_group']+'.heap'
    require(h['status']=='complete' and not h['errors'] and h['error_count']==0
            and not h['reader_stop_timed_out'] and len(samples)>=2, label+': incomplete observations')
    fields(h, dict(scope='whole_local_spark_jvm_heap', sample_count=len(samples),
        sampled_peak_used_bytes=max(s['used_bytes'] for s in samples),
        initial_used_bytes=samples[0]['used_bytes'], final_used_bytes=samples[-1]['used_bytes'],
        sampled_peak_committed_bytes=max(s['committed_bytes'] for s in samples),
        max_heap_bytes=max(s['max_bytes'] for s in samples),
        sampling_interval_seconds=config['heap_interval_seconds'],
        total_sampling_read_seconds=sum(s['read_seconds'] for s in samples)), label)
    target=config['heap_gb']*2**30
    require(h['observation_seconds']>=record['total_seconds'], label+': observation did not bracket timer')
    require(all(0 <= s['used_bytes'] <= s['committed_bytes'] <= s['max_bytes']
                and abs(s['max_bytes']-target)<=.05*target and s['read_seconds']>=0 for s in samples), label+': invalid sample')
    require([s['elapsed_seconds'] for s in samples]==sorted(s['elapsed_seconds'] for s in samples), label+': unordered samples')
    require(samples[-1]['elapsed_seconds']<=h['observation_seconds'], label+': sample outside observation')


def audit_summaries(folder, records):
    groups = defaultdict(list)
    for r in records:
        if not r['warmup']:
            groups[(r['case_id'],r['candidate'])].append(r)
    saved = read(folder,'summary.json')
    require(len(saved)==len(groups), 'Summary count mismatch')
    seen=set()
    for row in saved:
        key=(row['case_id'],row['candidate']);require(key in groups and key not in seen,'Unexpected/duplicate summary');seen.add(key)
        rs=groups[key]; used=rs if rs[0]['method']=='aqe_default' else [r for r in rs if r['comparison_eligible']]
        expected={k:rs[0][k] for k in CASE_FIELDS+('method','fixed_factor','candidate','case_id')}
        expected.update(measured_repetitions=len(rs),eligible_repetitions=sum(r['comparison_eligible'] for r in rs),
            comparison_group='reference_only' if rs[0]['method']=='aqe_default' else 'matched_sort_merge',
            median_seconds=median(r['total_seconds'] for r in used),
            min_seconds=min((r['total_seconds'] for r in used),default=None),
            max_seconds=max((r['total_seconds'] for r in used),default=None),
            median_sampling_seconds=median(r['sampling_seconds'] for r in used),
            skew_split_trials=sum(r['skew_join_split'] for r in used),
            broadcast_transitions=sorted(set(r['broadcast_transition'] for r in rs)))
        for name in ('sampled_peak_used_bytes','max_heap_bytes','sample_count'):
            expected['median_heap_'+name]=median(r['heap'][name] for r in used if r['heap'][name] is not None)
        for name in ('shuffle_read_bytes','shuffle_write_bytes','disk_bytes_spilled','memory_bytes_spilled',
                     'peak_execution_memory_bytes','task_duration_ms_max','task_duration_ms_p50','task_duration_max_to_median'):
            expected['median_'+name]=median(r['metrics'][name] for r in used if r['metrics'].get(name) is not None)
        same(row,expected,'summary '+str(key))
    return len(saved)


def audit_pairs(folder, records):
    pairs=read(folder,'paired_comparisons.json'); expected={}
    cases=defaultdict(list)
    for r in records:
        if not r['warmup'] and r['phase'] not in ('aqe_tuning','fixed_tuning'):
            cases[r['case_id']].append(r)
    for caseid,rs in cases.items():
        baselines={r['repetition']:r for r in rs if r['method']=='aqe'}
        for method in ('fixed','adaptive'):
            salted=[r for r in rs if r['method']==method]
            if not salted:continue
            matched=[]
            for r in salted:
                b=baselines.get(r['repetition']);require(b is not None,'Missing paired baseline')
                require(b['comparison_eligible'] and r['comparison_eligible'],'Ineligible controlled pair')
                for k in CASE_FIELDS+('effective_sql',):same(r[k],b[k],'pair '+caseid+'.'+k)
                matched.append((b,r))
            bm=median(b['total_seconds'] for b,r in matched);sm=median(r['total_seconds'] for b,r in matched)
            meta={k:salted[0][k] for k in ('phase','distribution','rows','data_seed','cores','heap_gb',
                 'sample_fraction','target_rows','max_splits','replica_budget','fixed_factor')}
            expected[(caseid,method)]=dict(**meta,case_id=caseid,method=method,paired_repetitions=len(matched),
                excluded_repetitions=0,aqe_median_seconds=bm,salted_median_seconds=sm,aqe_over_salted_speedup=bm/sm,
                pair_speedups=[b['total_seconds']/r['total_seconds'] for b,r in matched])
    require(len(pairs)==len(expected),'Pair summary count mismatch')
    seen=set()
    for row in pairs:
        key=(row['case_id'],row['method']);require(key in expected and key not in seen,'Unexpected/duplicate pair summary');seen.add(key)
        same(row,expected[key],'pair summary '+str(key))
    return len(pairs)


def audit_join_study(folder):
    config=read(folder,'config.json'); protocol=read(folder,'protocol.json'); completion=read(folder,'completion.json')
    require(completion['status']=='complete','Experiment is not complete')
    require(completion['phase']==config['phase'],'Completion/config phase mismatch')
    source_count=source_audit(folder)
    from skewjoin.plans import analyze_join_plans, classify_comparison
    records=read(folder,'runs.json'); selection=read(folder,'selection.json')
    require(not(set(config['validation_seeds'])&set(config['test_seeds'])),'Validation/test seed leakage')
    require(selection['validation_seeds']==config['validation_seeds'] and selection['test_seeds']==config['test_seeds'],
            'Selection/config seed mismatch')
    grid,expected_checks=declared_grid(config,protocol,selection)
    require(len(records)==len(grid),'Declared execution count mismatch')
    require(completion['total_executions']==len(records),'Completion execution count mismatch')
    profiles={p['name']:p['settings'] for p in protocol['aqe_profiles']}
    require(selection['selected_profile'] in profiles,'Selected AQE profile not declared')
    same(selection['selected_settings'],profiles[selection['selected_profile']],'selected profile settings')
    if config['phase']=='main':
        for phase,names,key in [('aqe_tuning',list(profiles),'aqe'),
            ('fixed_tuning',['fixed_'+str(f) for f in config['fixed_factors']],'fixed')]:
            winner,scores=recompute_selection(records,names,phase)
            require(selection[key]['selected_candidate']==winner,'Wrong validation winner')
            same(selection[key]['scores'],scores,key+' scores')
        require(selection['selected_profile']==selection['aqe']['selected_candidate'],'AQE selection aliases differ')
        require(selection['fixed_factor']==int(selection['fixed']['selected_candidate'].split('_')[1]),'Fixed selection aliases differ')
        same(read(folder,'aqe_selection.json'),dict(**selection['aqe'],selected_settings=selection['selected_settings']), 'AQE selection file')
    else:
        source=Path(config['cli']['selection'])
        if not source.is_absolute():source=ROOT/source
        require(source.is_file(),'Frozen selection source unavailable; restore it for provenance verification')
        same(selection,json.loads(source.read_text()),'copied frozen selection')
        require(read(source.parent,'completion.json')['status']=='complete','Source selection experiment incomplete')
    seen=set(); groups=set(); allocations={}; digests={}
    for r in records:
        key=(r['case_id'],r['candidate'],r['repetition'])
        require(key in grid and key not in seen,'Unexpected/duplicate trial');seen.add(key)
        fields(r,grid[key],'declared trial '+str(key))
        group=r['case_id']+'__'+r['candidate']+'__'+str(r['repetition'])
        require(r['job_group']==group and group not in groups,'Incorrect/duplicate job group');groups.add(group)
        require(r['sample_seed']==r['data_seed']+max(r['repetition'],0)*97,'Unexpected sample seed')
        require(math.isfinite(r['total_seconds']) and r['total_seconds']>0,'Invalid runtime')
        require(r['sampling_seconds']>=0 and r['allocation_seconds']>=0 and r['remaining_execution_seconds']>=0,'Negative timing component')
        same(r['total_seconds'],r['sampling_seconds']+r['allocation_seconds']+r['remaining_execution_seconds'],group+'.timing sum')
        require(r['output_rows']==r['rows'],'Output row count mismatch')
        dataid=(r['rows'],r['data_seed'],r['distribution'])
        digest=(r['output_rows'],r['checksum'])
        require(digests.setdefault(dataid,digest)==digest,'Output fingerprints differ for identical data')
        initial=(folder/'plans'/f'{group}.initial.txt').read_text();final=(folder/'plans'/f'{group}.final.txt').read_text()
        features=analyze_join_plans(initial,final);fields(r,features,group+'.reparsed plans')
        eligibility=classify_comparison(r['method'],features);fields(r,eligibility,group+'.eligibility')
        if r['method']=='aqe_default':
            require(not r['comparison_eligible'],'Unrestricted reference entered comparison')
        else:
            profile=r['candidate'] if r['phase']=='aqe_tuning' else selection['selected_profile']
            require(r['profile']==profile,'Wrong frozen profile')
            expected=dict(profiles[profile]);expected['spark.sql.adaptive.enabled']=str(r['method']!='ordinary').lower()
            fields(r['effective_sql'],expected,group+'.effective settings')
            require(r['comparison_eligible'] and r['configuration_matches_profile'],'Controlled trial ineligible')
        require(r['effective_sql']['spark.sql.shuffle.partitions']==str(config['partitions']),'Wrong shuffle partition count')
        require(r['effective_sql']['spark.sql.files.maxPartitionBytes']==str(config['scan_partition_bytes']),'Wrong scan target')
        allocation=read(folder,'allocations/'+group+'.json');allocations[key]=allocation
        splits=allocation['splits'];hot=allocation['hot_estimates']
        fields(r,dict(detected_hot_keys=len(hot),salted_keys=sum(v>1 for v in splits.values()),
            extra_customer_rows=sum(v-1 for v in splits.values()),max_fanout=max(splits.values(),default=1)),group+'.allocation accounting')
        require(all(v>r['target_rows'] for v in hot.values()),'Invalid hot-key threshold')
        if r['method']=='fixed':require(all(v==r['fixed_factor'] for v in splits.values()) and set(splits)==set(hot),'Fixed allocation mismatch')
        if r['method']=='adaptive':
            require(all(isinstance(v,int) and 1<=v<=r['max_splits'] for v in splits.values()),'Invalid adaptive fanout')
            require(set(splits)==set(hot) and r['extra_customer_rows']<=r['replica_budget'],'Adaptive budget/key mismatch')
            same(splits,{str(k):v for k,v in independent_allocate({int(k):v for k,v in hot.items()},r['target_rows'],r['max_splits'],r['replica_budget']).items()},group+'.recomputed policy')
        if r['method'] not in ('fixed','adaptive'):
            require(not splits and not hot and r['sampled_rows'] is None and r['sampling_seconds']==0,'Unexpected ordinary/reference profiling')
        audit_heap(r,config)
    require(seen==set(grid),'Missing declared trials')
    indexed={(r['case_id'],r['method'],r['repetition']):r for r in records if r['phase'] not in ('aqe_tuning','fixed_tuning')}
    for key,r in indexed.items():
        if r['method']=='adaptive' and (r['case_id'],'fixed',r['repetition']) in indexed:
            f=indexed[(r['case_id'],'fixed',r['repetition'])]
            same(r['sample_seed'],f['sample_seed'],'paired sample seed')
            same(r['sampled_rows'],f['sampled_rows'],'paired sample size')
            same(allocations[(r['case_id'],r['candidate'],r['repetition'])]['hot_estimates'],
                 allocations[(f['case_id'],f['candidate'],f['repetition'])]['hot_estimates'],'paired sampled hot keys')
    checks=read(folder,'correctness.json')
    require(len(checks)==len(expected_checks),'Exact check count mismatch')
    require({(c['case_id'],c['method']) for c in checks}==expected_checks,'Exact check coverage mismatch')
    require(all(c['exact_multiset_equal'] is True and c['repetition']==0 for c in checks),'Failed or mislabeled exact check')
    env=read(folder,'environment.json');target=config['heap_gb']*2**30
    require(abs(env['observed_max_heap_bytes']-target)<=.05*target,'Wrong actual heap cap')
    require(env['spark_master']==f"local[{config['cores']}]",'Wrong Spark master')
    events=raw_events(folder,groups,records,timestamp(selection['frozen_at_utc']))
    summaries=audit_summaries(folder,records);pairs=audit_pairs(folder,records)
    measured=[r for r in records if not r['warmup']];controlled=[r for r in measured if r['method']!='aqe_default']
    fields(read(folder,'verification.json'),dict(passed=True,total_executions=len(records),measured=len(measured),
        controlled_measured=len(controlled),broadcast_references=sum(r['main_join_broadcast'] for r in measured if r['method']=='aqe_default'),
        exact_multiset_checks=len(checks),all_exact_checks_passed=True,paired_comparisons=pairs,
        all_heap_observations_complete=True,same_sampled_hot_keys=True,source_hashes_unchanged=True), 'saved verification')
    return dict(status='passed',kind='final_join_study',phase=config['phase'],directory=str(folder),
        executions=len(records),measured_trials=len(measured),controlled_measured_trials=len(controlled),
        reference_measured_trials=len(measured)-len(controlled),exact_checks=len(checks),
        summaries_recomputed=summaries,paired_comparisons_recomputed=pairs,
        source_modules_verified=source_count,raw_events=events,
        validation_selection_recomputed=config['phase']=='main',plans_reparsed=True,
        same_sampled_hot_keys=True,heap_samples_recomputed=True,
        caveat='Read-only saved-evidence audit. Does not rerun Spark or prove statistical/general-cluster conclusions.')


def independent_allocate(estimates,target,cap,budget):
    """Straightforward scan-based equivalent, independent of production heap."""
    result={k:1 for k in estimates}
    while budget:
        eligible=[k for k,v in estimates.items() if result[k]<cap and v/result[k]>target]
        if not eligible:break
        k=min(eligible,key=lambda k:(-estimates[k]/result[k],k))
        result[k]+=1;budget-=1
    return result


def independent_accuracy(truth,estimates,target):
    ah={k for k,v in truth.items() if v>target};ph={k for k,v in estimates.items() if v>target}
    error=[estimates.get(k,0)-v for k,v in truth.items()]
    rel=[abs(estimates.get(k,0)-v)/v for k,v in truth.items()]
    hotrel=[abs(estimates.get(k,0)-truth[k])/truth[k] for k in ah]
    total=sum(truth.values());tp=len(ah&ph);fp=len(ph-ah);fn=len(ah-ph)
    return dict(true_rows=total,true_distinct_keys=len(truth),sampled_distinct_keys=sum(v>0 for v in estimates.values()),
        entirely_missed_keys=sum(estimates.get(k,0)==0 for k in truth),actual_hot_keys=len(ah),detected_hot_keys=len(ph),
        true_positive_hot_keys=tp,false_positive_hot_keys=fp,false_negative_hot_keys=fn,
        hot_precision=tp/len(ph) if ph else None,hot_recall=tp/len(ah) if ah else None,
        mean_absolute_relative_error=statistics.mean(rel),median_absolute_relative_error=statistics.median(rel),
        weighted_absolute_relative_error=sum(map(abs,error))/total,signed_total_relative_error=sum(error)/total,
        frequency_rmse_rows=math.sqrt(statistics.mean(e*e for e in error)),
        hot_mean_absolute_relative_error=statistics.mean(hotrel) if hotrel else None,
        hot_max_absolute_relative_error=max(hotrel) if hotrel else None)


def audit_sampling(folder):
    config=read(folder,'config.json');completion=read(folder,'completion.json');protocol=read(folder,'protocol.json')
    require(completion['status']=='complete','Sampling study incomplete');sources=source_audit(folder)
    records=read(folder,'accuracy_records.json');policies=read(folder,'policy_records.json')
    expected=set(itertools.product(config['distributions'],config['dataset_seeds'],config['sample_seeds'],config['fractions']))
    require(len(records)==len(expected),'Sampling profile count mismatch')
    require(protocol['expected_profiles']==len(records) and completion['accuracy_profiles']==len(records),'Sampling completion counts mismatch')
    truths={}; profiles={};seen=set()
    audits=read(folder,'dataset_audits.json')
    require(len(audits)==len(config['dataset_seeds'])*len(config['distributions']),'Dataset audit count mismatch')
    for audit in audits:
        ident=f"{audit['distribution']}__seed_{audit['dataset_seed']}"
        truth={int(k):v for k,v in read(folder,'truth/'+ident+'.json').items()}
        require(sum(truth.values())==config['rows'] and len(truth)<=config['keys'] and all(v>0 for v in truth.values()),'Invalid truth counts')
        require(audit['full_sample_matches_truth'] is True and audit['rows']==sum(truth.values())
                and audit['distinct_keys']==len(truth),'Failed full-fraction check')
        require(ident not in truths,'Duplicate sampling dataset audit');truths[ident]=truth
    for r in records:
        key=(r['distribution'],r['dataset_seed'],r['sample_seed'],r['fraction'])
        require(key in expected and key not in seen,'Missing/duplicate sampling case');seen.add(key)
        ident=f"{r['distribution']}__seed_{r['dataset_seed']}"
        trial=f"{ident}__p_{r['fraction']:g}__sample_{r['sample_seed']}"
        require(r['trial_id']==trial and r['target_rows']==config['target_rows'],'Sampling identity mismatch')
        p=read(folder,'profiles/'+trial+'.json');fields(p,r,'saved profile metadata')
        estimates={int(k):v for k,v in p['estimates'].items()};truth=truths[ident]
        require(set(estimates)<=set(truth) and all(v>0 for v in estimates.values()),'Invalid estimated keys')
        same(p['hot_estimates'],{str(k):v for k,v in estimates.items() if v>config['target_rows']},'saved hot estimates')
        same(r['sample_rows'],sum(v*r['fraction'] for v in estimates.values()),'sample count reconstructed')
        fields(r,independent_accuracy(truth,estimates,config['target_rows']),trial+'.accuracy')
        require(math.isfinite(r['profile_seconds']) and r['profile_seconds']>0,'Invalid profiler timing')
        profiles[trial]=(truth,estimates)
    expected_policy=len(records)*len(config['target_grid'])*len(config['split_grid'])*len(config['budget_grid'])
    require(len(policies)==expected_policy==protocol['expected_policy_rows']==completion['policy_rows'],'Policy grid count mismatch')
    seen=set();oracle_cache={}
    for r in policies:
        key=(r['trial_id'],r['target_rows'],r['max_splits'],r['replica_budget'])
        require(key not in seen and r['trial_id'] in profiles and r['target_rows'] in config['target_grid']
                and r['max_splits'] in config['split_grid'] and r['replica_budget'] in config['budget_grid'],'Invalid policy row');seen.add(key)
        truth,estimates=profiles[r['trial_id']];target=r['target_rows'];cap=r['max_splits'];budget=r['replica_budget']
        sampled=independent_allocate(estimates,target,cap,budget)
        oraclekey=(r['distribution'],r['dataset_seed'],target,cap,budget)
        if oraclekey not in oracle_cache:oracle_cache[oraclekey]=independent_allocate(truth,target,cap,budget)
        oracle=oracle_cache[oraclekey]
        actual_load=max(v/sampled.get(k,1) for k,v in truth.items());oracle_load=max(v/oracle.get(k,1) for k,v in truth.items())
        fields(r,dict(salted_keys=sum(v>1 for v in sampled.values()),extra_customer_rows=sum(v-1 for v in sampled.values()),
            maximum_fanout=max(sampled.values(),default=1),estimated_max_logical_group_rows=max((v/sampled.get(k,1) for k,v in estimates.items()),default=0),
            true_ideal_max_logical_group_rows=actual_load,exact_count_heuristic_ideal_max_group_rows=oracle_load,
            sampled_over_exact_count_ideal_load_ratio=actual_load/oracle_load,
            exact_count_extra_customer_rows=sum(v-1 for v in oracle.values()),
            keys_with_different_fanout=sum(sampled.get(k,1)!=oracle.get(k,1) for k in truth)), 'policy '+str(key))
    summaries=read(folder,'accuracy_summary.json');groups=defaultdict(list)
    for r in records:groups[(r['distribution'],r['fraction'])].append(r)
    require(len(summaries)==len(groups),'Sampling summary size mismatch');seen=set()
    for r in summaries:
        key=(r['distribution'],r['fraction']);require(key in groups and key not in seen,'Duplicate/unexpected accuracy summary');seen.add(key)
        rs=groups[key];tp=sum(v['true_positive_hot_keys'] for v in rs);fp=sum(v['false_positive_hot_keys'] for v in rs);fn=sum(v['false_negative_hot_keys'] for v in rs)
        expected_summary=dict(distribution=key[0],fraction=key[1],observations=len(rs),dataset_seeds=len({v['dataset_seed'] for v in rs}),
            sample_seeds=len({v['sample_seed'] for v in rs}),true_positive_hot_keys=tp,false_positive_hot_keys=fp,false_negative_hot_keys=fn,
            micro_hot_precision=tp/(tp+fp) if tp+fp else None,micro_hot_recall=tp/(tp+fn) if tp+fn else None)
        for name in ('weighted_absolute_relative_error','mean_absolute_relative_error','hot_mean_absolute_relative_error',
                     'hot_max_absolute_relative_error','signed_total_relative_error','entirely_missed_keys'):
            values=[v[name] for v in rs if v[name] is not None]
            expected_summary['mean_'+name]=statistics.mean(values) if values else None
            expected_summary['max_'+name]=max(values) if values else None
        same(r,expected_summary,'accuracy summary '+str(key))
    events=raw_events(folder,profiles)
    return dict(status='passed',kind='sampling_study',directory=str(folder),profiles_recomputed=len(records),
        policy_rows_recomputed=len(policies),summaries_recomputed=len(summaries),full_fraction_checks_recorded=len(audits),
        source_modules_verified=sources,raw_events=events,
        caveat='Full-fraction checks are recorded runtime assertions; accuracy/policy statistics independently recomputed from saved profiles and exact-count files.')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directories',type=Path,nargs='+')
    args=parser.parse_args();reports=[]
    try:
        for path in args.directories:
            folder=path.resolve();config=read(folder,'config.json')
            reports.append(audit_join_study(folder) if config.get('phase') in ('main','parameters','resource') else audit_sampling(folder))
    except (AssertionError,KeyError,ValueError,OSError) as error:
        print(json.dumps(dict(status='failed',error=f'{type(error).__name__}: {error}',completed_audits=reports),indent=2))
        return 1
    print(json.dumps(dict(status='passed',audits=reports),indent=2))
    return 0


if __name__=='__main__':
    raise SystemExit(main())
