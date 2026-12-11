"""Independent standard-library checks of saved tuning and Spark event evidence."""
import sys,json,math,statistics,hashlib
from collections import defaultdict,Counter
from pathlib import Path
from datetime import datetime

p=Path(sys.argv[1]);root=Path(__file__).resolve().parents[1]
read=lambda name:json.loads((p/name).read_text())
test=read('runs.json');tuning=read('tuning_runs.json');all_runs=tuning+test
config=read('config.json');selection=read('tuning_selection.json');protocol=read('protocol.json')
checks=read('correctness.json');summary=read('summary.json')
assert config['seed']!=config['validation_seed']
assert len(tuning)==6*len(config['distributions'])*(config['tuning_repetitions']+1)
assert len(test)==5*len(config['distributions'])*(config['repetitions']+1)
assert len({r['job_group'] for r in all_runs})==len(all_runs)
for r in all_runs:
    assert r['data_seed']==(config['validation_seed'] if r['phase']=='tuning' else config['seed'])
    assert r['output_rows']==config['rows']
    if r['method']=='aqe_default':
        assert not r['comparison_eligible']
    else:
        assert r['comparison_eligible'] and r['configuration_matches_profile']
        assert r['initial_join_strategy']==r['final_join_strategy']=='sort_merge'
        if r['method']!='ordinary':assert r['final_plan_is_final'] is True
    for stage in ['initial','final']:assert (p/'plans'/f"{r['job_group']}.{stage}.txt").is_file()
for case in config['distributions']:
    for rep in range(config['repetitions']):
        matched=[r for r in test if r['distribution']==case and r['repetition']==rep and r['method'] in ('aqe','fixed','adaptive')]
        assert len(matched)==3 and all(r['effective_sql']==matched[0]['effective_sql'] for r in matched)
assert len(checks)==2*len(config['distributions']) and all(c['exact_multiset_equal'] for c in checks)
scores={}
for candidate in protocol['profiles']:
    medians=[statistics.median(r['total_seconds'] for r in tuning if not r['warmup'] and r['profile']==candidate['name']
                              and r['distribution']==case) for case in config['distributions']]
    scores[candidate['name']]=math.exp(sum(map(math.log,medians))/len(medians))
assert min(scores,key=scores.get)==selection['selected_profile']
for saved in selection['scores']:assert math.isclose(saved['geometric_mean_seconds'],scores[saved['profile']])
for item in summary['paired_comparisons']:
    a=[r for r in test if r['distribution']==item['distribution'] and r['method']=='aqe' and not r['warmup']]
    b=[r for r in test if r['distribution']==item['distribution'] and r['method']==item['method'] and not r['warmup']]
    assert item['paired_repetitions']==len(a)==len(b)==config['repetitions']
    assert math.isclose(item['aqe_over_salted_speedup'],statistics.median(r['total_seconds'] for r in a)/statistics.median(r['total_seconds'] for r in b))
for name,digest in read('source_hashes.json').items():
    assert hashlib.sha256((root/'skewjoin'/name).read_bytes()).hexdigest()==digest

owner={};tasks=defaultdict(list);jobs_started=set();jobs_ended=set();task_starts=set();task_ends=set()
failures=0;orphan=0;ungrouped=0;ended=False;first_test_job=None
for log in (p/'event_logs').iterdir():
    if log.name.startswith('.'):continue
    for line in log.open():
        e=json.loads(line);kind=e['Event']
        if kind=='SparkListenerJobStart':
            jobs_started.add(e['Job ID']);group=e.get('Properties',{}).get('spark.jobGroup.id')
            for sid in e['Stage IDs']:owner.setdefault(sid,group)
            if group and group.startswith('test__'):
                first_test_job=min(first_test_job or e['Submission Time'],e['Submission Time'])
        elif kind=='SparkListenerJobEnd':
            jobs_ended.add(e['Job ID']);assert e['Job Result']['Result']=='JobSucceeded'
        elif kind=='SparkListenerTaskStart':task_starts.add(e['Task Info']['Task ID'])
        elif kind=='SparkListenerTaskEnd':
            task_ends.add(e['Task Info']['Task ID'])
            failures+=e['Task End Reason']['Reason']!='Success'
            sid=e['Stage ID'];group=owner.get(sid)
            orphan+=sid not in owner
            if group is None:ungrouped+=1
            else:tasks[group].append(e)
        elif kind=='SparkListenerApplicationEnd':ended=True
assert ended and not failures and not orphan and jobs_started==jobs_ended and task_starts==task_ends
assert datetime.fromisoformat(selection['frozen_at_utc']).timestamp()*1000<=first_test_job
assert set(tasks)=={r['job_group'] for r in all_runs}
for r in all_runs:
    ts=tasks[r['job_group']];m=r['metrics'];assert len(ts)==m['successful_task_count']
    durations=[e['Task Info']['Finish Time']-e['Task Info']['Launch Time'] for e in ts]
    assert statistics.median(durations)==m['task_duration_ms_p50'] and max(durations)==m['task_duration_ms_max']
    raw={'executor_run_time_ms':0,'shuffle_read_bytes':0,'shuffle_write_bytes':0,
         'memory_bytes_spilled':0,'disk_bytes_spilled':0,'peak_execution_memory_bytes':0}
    for e in ts:
        tm=e['Task Metrics'];readm=tm.get('Shuffle Read Metrics',{})
        raw['executor_run_time_ms']+=tm['Executor Run Time']
        raw['shuffle_read_bytes']+=readm.get('Local Bytes Read',0)+readm.get('Remote Bytes Read',0)
        raw['shuffle_write_bytes']+=tm.get('Shuffle Write Metrics',{}).get('Shuffle Bytes Written',0)
        raw['memory_bytes_spilled']+=tm['Memory Bytes Spilled'];raw['disk_bytes_spilled']+=tm['Disk Bytes Spilled']
        raw['peak_execution_memory_bytes']=max(raw['peak_execution_memory_bytes'],tm['Peak Execution Memory'])
    assert all(m[k]==v for k,v in raw.items())
verification=dict(status='passed',groups=len(all_runs),validation_measured=sum(not r['warmup'] for r in tuning),
    test_measured=sum(not r['warmup'] for r in test),test_matched=sum(not r['warmup'] and r['comparison_eligible'] for r in test),
    test_broadcast_excluded=sum(not r['warmup'] and r['main_join_broadcast'] and not r['comparison_eligible'] for r in test),
    task_count=len(task_ends),grouped_task_count=sum(map(len,tasks.values())),ungrouped_task_count=ungrouped,
    jobs=len(jobs_ended),failed_tasks=failures,orphan_tasks=orphan,source_hashes_match=True,
    validation_only_selection=True,identical_aqe_and_salting_settings=True,exact_checks_passed=len(checks))
(p/'verification.json').write_text(json.dumps(verification,indent=2)+'\n')
(p/'AUDIT.md').write_text('# Saved experiment audit\n\n'+
    'The standard-library audit in scripts/audit_run.py passed. It recomputes candidate scores and paired ratios; checks distinct validation/test seeds, frozen selection before test jobs, matched configurations and plan-record eligibility; and verifies raw Spark task/job lifecycles and grouped resource totals. It does not rerun the benchmark.\n\n'+
    '\n'.join(f'- {k}: {v}' for k,v in verification.items())+'\n\n'+
    'The main comparison excludes broadcast references. Main sort-merge eligibility is checked from saved record fields and both raw plan files are retained. The plan parser is separately tested, including an actual AQE broadcast conversion. Timing remains a local bounded-grid experiment; no global-optimality or distributed-speedup conclusion follows.\n')
print(json.dumps(verification,indent=2))
