"""Report tuned, matched-strategy results separately from broadcast diagnostics."""
import argparse
import json
from pathlib import Path
from collections import Counter

LABELS={'ordinary':'AQE off','aqe':'Tuned AQE','fixed':'Fixed salting','adaptive':'Adaptive salting'}
CASES={'uniform':'Uniform','single_hot':'40% hot key','finite_zipf':'Finite Zipf 1.2'}

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('results',type=Path)
    p=parser.parse_args().results
    summary=json.loads((p/'summary.json').read_text());config=json.loads((p/'config.json').read_text())
    selection=json.loads((p/'tuning_selection.json').read_text())
    runs=json.loads((p/'runs.json').read_text());tuning=json.loads((p/'tuning_runs.json').read_text())
    checks=json.loads((p/'correctness.json').read_text())
    rows={(r['distribution'],r['method']):r for r in summary['rows']}
    cases={k:v for k,v in CASES.items() if k in config['distributions']}
    if 'single_hot' in cases:cases['single_hot']=f"{config['hot_fraction']:.0%} hot key"
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'font.family':'DejaVu Sans','font.size':9,
        'axes.spines.top':False,'axes.spines.right':False,'axes.spines.left':False})
    fig,axs=plt.subplots(1,len(cases),figsize=(3+1.95*len(cases),3),sharex=True,sharey=True,squeeze=False)
    axes=axs.ravel()
    xmax=max((r['max_seconds'] or 0) for r in summary['rows'] if r['comparison_group']=='matched_sort_merge')*1.12
    for ax,(case,title) in zip(axes,cases.items()):
        for y,(method,label) in enumerate(LABELS.items()):
            r=rows[case,method]
            if r['median_seconds'] is None:continue
            ax.barh(y,r['median_seconds'],height=.53,color='#19766f' if method=='adaptive' else '#5c6770',zorder=2)
            ax.errorbar(r['median_seconds'],y,xerr=[[r['median_seconds']-r['min_seconds']],
                [r['max_seconds']-r['median_seconds']]],fmt='none',ecolor='#1d252b',capsize=3,lw=1,zorder=3)
        ax.set_title(title,fontweight='bold',fontsize=10,pad=10)
        ax.set_xlim(0,xmax or 1);ax.grid(axis='x',color='#e5e7e9',lw=.6,zorder=0)
        ax.set_yticks(range(len(LABELS)),list(LABELS.values()));ax.tick_params(axis='y',length=0)
        ax.set_xlabel('End-to-end seconds')
    axes[0].invert_yaxis();fig.subplots_adjust(left=.19,right=.99,bottom=.25,top=.85,wspace=.15)
    fig.text(.19,.06,'Bars: eligible-trial medians. Whiskers: min–max. Broadcast references excluded.',fontsize=8.5)
    fig.savefig(p/'runtime_comparison.png',dpi=220,facecolor='white')
    fig.savefig(p/'runtime_comparison.pdf',facecolor='white');plt.close(fig)
    lines=['# AQE feedback implementation and measured results','',
        f"Selected AQE profile: **{selection['selected_profile']}**. Tuning uses seed {config['validation_seed']}; held-out tests use seed {config['seed']}.",
        f"Each dataset has {config['rows']:,} orders and {config['keys']:,} customers; local[{config['cores']}], {config['partitions']} initial shuffle partitions.",'',
        '## AQE tuning','',
        'The six profiles were declared before measurements. Each was tested with one warmup and '+str(config['tuning_repetitions'])+' randomized measured repetitions per validation workload. The winner minimizes the equal-weight geometric mean of workload median runtimes. Normalizing each workload by its default-profile median gives the same ordering.',
        'The selected profile was frozen before generating test-seed workloads and reused unchanged for AQE, fixed salting, and adaptive salting. This is tuning over a bounded grid, not an optimality claim.','',
        '| Profile | '+ ' | '.join(cases.values())+' | Geometric mean seconds | Eligible |',
        '|---|'+'---:|'*(len(cases)+1)+'---|']
    for s in selection['scores']:
        lines.append('| '+s['profile']+' | '+' | '.join(f"{s['median_seconds_by_distribution'][c]:.3f}" for c in cases)
            +f" | {s['geometric_mean_seconds']:.3f} | {s['eligible']} |")
    lines+=['','## Held-out matched sort-merge comparison','',
        'All rows below require initial and final main sort-merge joins, valid final AQE state, and matching declared configuration. The tiny salting-map lookup broadcasts do not change the main join strategy. Sampling and plan inspection are included in runtime.','',
        '| Method | '+' | '.join(cases.values())+' |','|---|'+'---:|'*len(cases)]
    for method,label in LABELS.items():
        vals=[]
        for case in cases:
            r=rows[case,method]
            vals.append('excluded' if r['median_seconds'] is None else
                f"{r['median_seconds']:.3f} ({r['min_seconds']:.3f}–{r['max_seconds']:.3f}; n={r['eligible_repetitions']})")
        lines.append('| '+label+' | '+' | '.join(vals)+' |')
    lines+=['','Entries are median seconds (observed minimum–maximum; eligible repetitions). Ranges are not confidence intervals.','',
        '| Workload | Salting method | Matched pairs | AQE median / salting median |','|---|---|---:|---:|']
    for c in summary['paired_comparisons']:
        value=c['aqe_over_salted_speedup']
        lines.append(f"| {cases[c['distribution']]} | {LABELS[c['method']]} | {c['paired_repetitions']} | "+('N/A' if value is None else f'{value:.3f}')+' |')
    lines+=['','Ratios above 1 mean salting was faster. Ratios use only repetitions with eligible, identically configured AQE and salting runs. Broadcast references never enter them.','',
        '## Broadcast diagnostics excluded from effectiveness comparisons','',
        '| Workload | Initial main join | Final main join | Transition | Median seconds | Measured trials |',
        '|---|---|---|---|---:|---:|']
    for case in cases:
        r=rows[case,'aqe_default']
        lines.append(f"| {cases[case]} | {', '.join(r['initial_strategies'])} | {', '.join(r['final_strategies'])} | {', '.join(r['broadcast_transitions'])} | {r['median_seconds']:.3f} | {r['total_repetitions']} |")
    lines+=['','These reference timings document planner behavior only. They are not evidence that salting is better or worse. A planned broadcast is explicitly different from an AQE conversion after execution begins.','',
        '## Validation and limitations','',
        f"- Validation: {sum(not r['warmup'] for r in tuning)} measured runs and {sum(r['warmup'] for r in tuning)} warmups.",
        f"- Held-out tests: {sum(not r['warmup'] for r in runs)} measured runs and {sum(r['warmup'] for r in runs)} warmups.",
        f"- Exact dataset checks: {sum(c['exact_multiset_equal'] for c in checks)}/{len(checks)} passed.",
        f"- Held-out main broadcast runs excluded: {sum(not r['warmup'] and r['main_join_broadcast'] for r in runs)}.",
        f"- Measured AQE skew-split runs in tuning: {sum(not r['warmup'] and r['skew_join_split'] for r in tuning)}.",
        f"- Measured AQE skew-split runs in held-out controlled methods: {sum(not r['warmup'] and r['method']!='aqe_default' and r['skew_join_split'] for r in runs)}.",
        '- Single-machine measurements do not establish distributed-network benefits. Candidate selection is limited to the declared grid and validation seed.',
        '- Fixed salting factor remains predeclared. Larger dimensions, broader tuning seeds and workload shifts remain future experiments.',
        '- Runtime variability includes sampling seeds, JVM behavior and filesystem cache effects. Grouped task metrics mix phases.','',
        'Evidence: protocol.json, tuning_runs.csv, tuning_selection.json, runs.csv, summary.json, dataset_audits.json, correctness.json, plans/, allocations/, and event_logs/.']
    (p/'RESULTS.md').write_text('\n'.join(lines)+'\n');print(p/'RESULTS.md')

if __name__=='__main__':main()
