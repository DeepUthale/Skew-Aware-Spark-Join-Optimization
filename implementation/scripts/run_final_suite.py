"""Run the declared local suite sequentially, each phase in a fresh Python/JVM.

Usage: .venv/bin/python scripts/run_final_suite.py --prefix results/my_final
Use --resume-complete only to retain successfully completed, source-matching
phases. Incomplete output directories are never overwritten or silently reused.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from skewjoin.runtime import configure_environment


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--prefix',type=Path,required=True)
    p.add_argument('--resume-complete',action='store_true')
    args=p.parse_args()
    configure_environment()
    os.environ['PYTHONPATH']=str(ROOT)+os.pathsep+os.environ.get('PYTHONPATH','')
    prefix=args.prefix.resolve()
    main_dir=Path(str(prefix)+'_main')
    selection=main_dir/'selection.json'
    phases=[('sampling','skewjoin.sampling_study',[]),('main','skewjoin.final_study',[]),
        ('parameters','skewjoin.final_study',['--phase','parameters','--selection',str(selection),'--input-root',str(main_dir)])]
    for cores,heap in [(2,2),(1,2),(4,2),(2,1)]:
        phases.append((f'resource_c{cores}_h{heap}','skewjoin.final_study',
            ['--phase','resource','--selection',str(selection),'--input-root',str(main_dir),
             '--cores',str(cores),'--heap-gb',str(heap)]))
    for name,module,extra in phases:
        out=Path(str(prefix)+'_'+name)
        if out.exists():
            if not args.resume_complete or not (out/'completion.json').exists():
                raise RuntimeError(f'Refusing existing/incomplete evidence directory: {out}')
            for file,digest in json.loads((out/'source_hashes.json').read_text()).items():
                current=ROOT/'skewjoin'/file
                if not current.exists() or hashlib.sha256(current.read_bytes()).hexdigest()!=digest:
                    raise RuntimeError(f'Recorded source differs for {out}: {file}')
            verification=json.loads((out/'verification.json').read_text())
            if not verification.get('passed'):
                raise RuntimeError(f'Unverified phase: {out}')
            print('Retaining verified '+str(out),flush=True)
            continue
        command=[sys.executable,'-m',module,'--output',str(out),*extra]
        log=Path(str(prefix)+'_'+name+'.log')
        print('Running '+name+'; log '+str(log),flush=True)
        with log.open('w') as stream:
            subprocess.run(command,cwd=ROOT,stdout=stream,stderr=subprocess.STDOUT,check=True)
        if not (out/'completion.json').exists():
            raise RuntimeError('Phase exited without completion marker')
    print('All declared local phases completed: '+str(prefix),flush=True)


if __name__=='__main__':main()
