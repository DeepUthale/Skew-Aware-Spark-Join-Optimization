"""Recompute final descriptive tables and figures from completed evidence."""
from pathlib import Path
import argparse
from collections import Counter
import csv
import json
import statistics as st
import xml.etree.ElementTree as ET

METHODS=['ordinary','aqe','fixed','adaptive']
LABELS={'ordinary':'AQE off','aqe':'Tuned AQE','fixed':'Tuned fixed','adaptive':'Adaptive salting'}
DISTS=['uniform','single_hot','finite_zipf']
DLABELS={'uniform':'Uniform','single_hot':'40% hot key','finite_zipf':'Finite Zipf'}


def read(p):return json.loads(Path(p).read_text())


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prefix',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--primary-only',action='store_true')
    args=parser.parse_args();out=args.output.resolve();out.mkdir(parents=True,exist_ok=True)
    prefix=args.prefix.resolve()
    dirs={name:Path(str(prefix)+'_'+name) for name in ['main','sampling','parameters',
          'resource_c2_h2','resource_c1_h2','resource_c4_h2','resource_c2_h1']}
    if args.primary_only:dirs={k:v for k,v in dirs.items() if k in ('main','sampling')}
    for path in dirs.values():
        if read(path/'completion.json')['status']!='complete' or not read(path/'verification.json')['passed']:
            raise ValueError('Incomplete/unverified evidence: '+str(path))
    selection=read(dirs['main']/'selection.json')
    summaries={k:read(v/'summary.json') for k,v in dirs.items() if k!='sampling'}
    runs={k:read(v/'runs.json') for k,v in dirs.items() if k!='sampling'}
    primary=[]
    for size in sorted({r['rows'] for r in summaries['main'] if r['phase']=='primary'}):
        for dist in DISTS:
            item=dict(rows=size,distribution=dist,methods={})
            for method in METHODS:
                rs=[r for r in summaries['main'] if r['phase']=='primary' and r['rows']==size and r['distribution']==dist and r['method']==method]
                values=[r['median_seconds'] for r in sorted(rs,key=lambda r:r['data_seed'])]
                item['methods'][method]=dict(median_seconds=st.median(values),min_seed_median_seconds=min(values),
                    max_seed_median_seconds=max(values),seed_medians=values,dataset_seeds=[r['data_seed'] for r in sorted(rs,key=lambda r:r['data_seed'])],
                    timing_repetitions_per_seed=rs[0]['measured_repetitions'],
                    median_sampling_seconds=st.median(r['median_sampling_seconds'] for r in rs))
            item['adaptive_over_aqe_runtime']=item['methods']['adaptive']['median_seconds']/item['methods']['aqe']['median_seconds']
            item['fixed_over_aqe_runtime']=item['methods']['fixed']['median_seconds']/item['methods']['aqe']['median_seconds']
            primary.append(item)
    measured=[r for values in runs.values() for r in values if not r['warmup']]
    references=[r for r in measured if r['method']=='aqe_default']
    primary_measured=[r for r in runs['main'] if r['phase']=='primary' and not r['warmup']]
    primary_pairs=read(dirs['main']/'paired_comparisons.json')
    counts=dict(total_executions=sum(len(rs) for rs in runs.values()),measured_executions=len(measured),
        primary_measured=len(primary_measured),primary_controlled=sum(r['method']!='aqe_default' for r in primary_measured),
        validation_measured=sum(r['phase'] in ('aqe_tuning','fixed_tuning') for r in measured),
        excluded_references=len(references),broadcast_transitions=dict(Counter(r['broadcast_transition'] for r in references)),
        exact_multiset_checks=sum(read(v/'verification.json')['exact_multiset_checks'] for k,v in dirs.items() if k!='sampling'),
        controlled_eligible=sum(r['comparison_eligible'] for r in measured if r['method']!='aqe_default'),
        primary_skew_split_trials=sum(r['skew_join_split'] for r in primary_measured if r['method']!='aqe_default'),
        validation_skew_split_trials=sum(r['skew_join_split'] for r in measured if r['phase'] in ('aqe_tuning','fixed_tuning')),
        adaptive_faster_primary_seed_cases=sum(r['aqe_over_salted_speedup']>1 for r in primary_pairs if r['method']=='adaptive'),
        adaptive_primary_seed_cases=sum(r['method']=='adaptive' for r in primary_pairs))
    sampling=read(dirs['sampling']/'accuracy_summary.json')
    policies=read(dirs['sampling']/'policy_records.json')
    resource=[]
    for name,ss in summaries.items():
        if not name.startswith('resource'):continue
        for dist in DISTS[1:]:
            item=dict(condition=name,distribution=dist,methods={})
            for method in METHODS:
                r=next(r for r in ss if r['distribution']==dist and r['method']==method)
                item['cores']=r['cores'];item['heap_gb']=r['heap_gb']
                item['methods'][method]={k:r[k] for k in ('median_seconds','min_seconds','max_seconds',
                    'median_heap_sampled_peak_used_bytes','median_heap_max_heap_bytes','median_shuffle_read_bytes',
                    'median_shuffle_write_bytes','median_disk_bytes_spilled','median_memory_bytes_spilled',
                    'median_task_duration_ms_max','median_task_duration_ms_p50','median_task_duration_max_to_median')}
            resource.append(item)
    parameter_summaries=summaries.get('parameters',[])
    rate=[]
    for dist in DISTS:
        for fraction in [.01,.05,.1]:
            matching=[r for r in parameter_summaries if r['phase']=='sampling_rate' and r['distribution']==dist and r['sample_fraction']==fraction]
            if not matching:continue
            item=dict(distribution=dist,fraction=fraction,methods={})
            for method in ('aqe','fixed','adaptive'):
                rs=[r for r in matching if r['method']==method]
                item['methods'][method]=dict(median_seconds=st.median(r['median_seconds'] for r in rs),
                    seed_medians=[r['median_seconds'] for r in rs],median_sampling_seconds=st.median(r['median_sampling_seconds'] for r in rs))
            rate.append(item)
    heap=[r['heap']['sampled_peak_used_bytes'] for r in measured]
    summary=dict(scope='Completed bounded local study' if not args.primary_only else 'Primary and sampling complete; other phases pending',
        aggregation='Median of three per-dataset-seed timing medians. Each seed median uses three trials. Ranges span seed medians, not confidence intervals.',
        selection=selection,counts=counts,primary=primary,sampling_accuracy=sampling,
        sampling_verification=read(dirs['sampling']/'verification.json'),resource=resource,sampling_rate=rate,
        policy_runtime=[r for r in parameter_summaries if r['phase']=='policy_oat'],
        heap_sampled_peak_range_bytes=[min(heap),max(heap)],
        phase_verifications={k:read(v/'verification.json') for k,v in dirs.items()},
        evidence={k:str(v) for k,v in dirs.items()})
    (out/'aggregate.json').write_text(json.dumps(summary,indent=2)+'\n')
    flat=[]
    for r in primary:
        for m,values in r['methods'].items():flat.append(dict(rows=r['rows'],distribution=r['distribution'],method=m,**values))
    with (out/'primary.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(flat[0]));w.writeheader();w.writerows(flat)
    lines=['# Final local evaluation results','',
      f"Frozen AQE profile: **{selection['selected_profile']}**. Frozen fixed factor: **{selection['fixed_factor']}**.",
      'AQE and fixed-factor selection used 1M-row validation data (seeds1729,2718), then remained unchanged across all held-out sizes/resources.',
      'Factor1, if selected, means profiling without key splitting. It is a no-salting control within the declared factor grid.','',
      '## Primary held-out results','',summary['aggregation'],'',
      '| Orders | Workload | AQE off (s) | Tuned AQE (s) | Tuned fixed (s) | Adaptive (s) | Adaptive/AQE runtime |',
      '|---:|---|---:|---:|---:|---:|---:|']
    for r in primary:
        values=' | '.join(f"{r['methods'][m]['median_seconds']:.3f}" for m in METHODS)
        lines.append(f"| {r['rows']:,} | {DLABELS[r['distribution']]} | {values} | {r['adaptive_over_aqe_runtime']:.2f}× |")
    lines+=['','Ratios below1 mean adaptive was faster. Broadcast references never enter these numbers.','',
      '## Evidence counts','',*[f'- {k}: {v}' for k,v in counts.items()],
      '', '## Sampling accuracy','',
      '| Workload | Sample | Weighted absolute count error | Hot precision | Hot recall |',
      '|---|---:|---:|---:|---:|']
    for r in sampling:
        precision='undefined' if r['micro_hot_precision'] is None else f"{r['micro_hot_precision']:.0%}"
        recall='undefined' if r['micro_hot_recall'] is None else f"{r['micro_hot_recall']:.0%}"
        lines.append(f"| {DLABELS[r['distribution']]} | {r['fraction']:.0%} | {r['mean_weighted_absolute_relative_error']:.1%} | {precision} | {recall} |")
    lines+=['','Error includes unsampled rare keys as zero estimates. Hot detection uses the strict100K threshold; uniform has no true/predicted hot keys. Perfect observed detection is not a guarantee near the threshold.','',
      '## Interpretation limits','',
      '- Single-machine local Spark; 1/2/4 execution threads are not cluster nodes.',
      '- Fixed5K-key dimension and32-byte payload; outer/many-to-many joins are outside the implemented contract.',
      '- Global tuning at1M/2threads/2GiB is transferred to other conditions, not reoptimized for each one.',
      '- Whole-local-JVM sampled heap includes driver/executor state and retained objects;50ms polling may miss peaks. No forced GC.',
      '- Task max/median pools profiling and execution stages. It is not isolated join-stage imbalance.',
      '- Resource cases use one dataset seed and three timings; primary uses three seeds. Ranges are descriptive.',
      '- Correctness checks are outside timing. Full-row hash/count consumption, profiling and plan inspection are inside timing.',
      '- All declared local deliverables can be completed without demonstrating a speedup; multi-node/network studies remain optional.']
    (out/'RESULTS.md').write_text('\n'.join(lines)+'\n')
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    colors={'ordinary':'#9ba9b1','aqe':'#234d64','fixed':'#68a099','adaptive':'#ad6b41'}
    plt.rcParams.update({'font.family':'DejaVu Sans','font.size':10,'axes.spines.top':False,'axes.spines.right':False})
    fig,axes=plt.subplots(1,3,figsize=(11,3.6),sharey=True)
    for ax,dist in zip(axes,DISTS):
        rr=[r for r in primary if r['distribution']==dist]
        xs=list(range(len(rr)))
        for m in METHODS:
            med=[r['methods'][m]['median_seconds'] for r in rr]
            err=[[r['methods'][m]['median_seconds']-r['methods'][m]['min_seed_median_seconds'] for r in rr],
                 [r['methods'][m]['max_seed_median_seconds']-r['methods'][m]['median_seconds'] for r in rr]]
            ax.errorbar(xs,med,yerr=err,color=colors[m],marker='o',capsize=3,label=LABELS[m],lw=1.8,ms=4)
        ax.set_xticks(xs,[f"{r['rows']/1e6:g}M" for r in rr]);ax.set_title(DLABELS[dist]);ax.set_xlabel('Order rows')
        ax.set_ylim(bottom=0);ax.grid(axis='y',alpha=.18)
    axes[0].set_ylabel('End-to-end seconds')
    handles,labels=axes[0].get_legend_handles_labels();fig.legend(handles,labels,loc='upper center',ncol=4,bbox_to_anchor=(.5,1.04),frameon=False)
    fig.tight_layout(rect=(0,0,1,.94));fig.savefig(out/'primary_runtime.png',dpi=190,bbox_inches='tight');fig.savefig(out/'primary_runtime.pdf',bbox_inches='tight');plt.close(fig)
    fig,ax=plt.subplots(figsize=(7,3.2))
    for dist,color in zip(DISTS,['#234d64','#ad6b41','#68a099']):
        rr=[r for r in sampling if r['distribution']==dist]
        ax.plot([r['fraction']*100 for r in rr],[r['mean_weighted_absolute_relative_error']*100 for r in rr],
                marker='o',label=DLABELS[dist],color=color)
    ax.set_xlabel('Rows sampled (%)');ax.set_ylabel('Weighted absolute count error (%)');ax.set_ylim(bottom=0)
    ax.set_xticks([1,5,10,20]);ax.grid(axis='y',alpha=.2);ax.legend(frameon=False);fig.tight_layout()
    fig.savefig(out/'sampling_error.png',dpi=190);fig.savefig(out/'sampling_error.pdf');plt.close(fig)
    if resource:
        fig,axes=plt.subplots(1,2,figsize=(10,3.4),sharey=True)
        order=['resource_c2_h2','resource_c1_h2','resource_c4_h2','resource_c2_h1']
        for ax,dist in zip(axes,DISTS[1:]):
            rr=[next(r for r in resource if r['condition']==c and r['distribution']==dist) for c in order]
            for j,m in enumerate(['aqe','fixed','adaptive']):
                ax.bar([x+(j-1)*.24 for x in range(4)],[r['methods'][m]['median_seconds'] for r in rr],width=.23,color=colors[m],label=LABELS[m])
            ax.set_xticks(range(4),['2 threads\n2 GiB','1 thread\n2 GiB','4 threads\n2 GiB','2 threads\n1 GiB'])
            ax.set_title(DLABELS[dist]);ax.grid(axis='y',alpha=.15);ax.set_axisbelow(True)
        axes[0].set_ylabel('End-to-end seconds');fig.legend(*axes[0].get_legend_handles_labels(),loc='upper center',ncol=3,frameon=False,bbox_to_anchor=(.5,1.04))
        fig.tight_layout(rect=(0,0,1,.94));fig.savefig(out/'resource_runtime.png',dpi=190,bbox_inches='tight');fig.savefig(out/'resource_runtime.pdf',bbox_inches='tight');plt.close(fig)
    print(out/'aggregate.json')


if __name__=='__main__':main()
