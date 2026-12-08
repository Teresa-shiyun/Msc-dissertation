"""Run unit tests and validate saved experiment data."""
from __future__ import annotations
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
from datetime import datetime,timezone,timedelta
import xml.etree.ElementTree as ET

sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parents[1]
ROOT=HERE.parent
from offline_validate import sha256,validate


def inventory():
    records={}
    for directory,dirs,files in os.walk(ROOT):
        dirs[:]=[d for d in dirs if d not in {'.git','validation'}]
        for name in files:
            p=Path(directory)/name
            records[p.relative_to(ROOT).as_posix()]={'sha256':sha256(p),'bytes':p.stat().st_size}
    return records


def main():
    started=datetime.now(timezone.utc)
    out=HERE/'results'/started.strftime('%Y%m%dT%H%M%S%fZ')
    out.mkdir(parents=True,exist_ok=False)
    before=inventory()
    (out/'original_files_before.json').write_text(json.dumps(before,ensure_ascii=False,indent=2),encoding='utf-8')
    versions={}
    for name in ['pytest','PyYAML','requests','kubernetes','pandas','numpy','scipy']:
        try:versions[name]=importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:versions[name]='NOT_INSTALLED'
    environment={'python_executable':sys.executable,'python_version':sys.version,'platform':platform.platform(),
        'package_versions':versions,'execution_started_utc':started.isoformat(),
        'execution_started_asia_shanghai':started.astimezone(timezone(timedelta(hours=8))).isoformat(),
        'dependency_changes':'NONE: existing Python environment; no install/upgrade',
        'kubernetes_sdk_testing':'Explicit boundary mocks; real package unavailable' if versions['kubernetes']=='NOT_INSTALLED' else 'External interfaces mocked'}
    (out/'environment.json').write_text(json.dumps(environment,indent=2),encoding='utf-8')
    cmd=[sys.executable,'-B','-m','pytest','-c',str(HERE/'pytest.ini'),str(HERE/'tests'),
         '-p','no:cacheprovider','--basetemp',str(out/'pytest_temp'),'-v',
         '--junitxml='+str(out/'unit_test_results.xml')]
    env=os.environ.copy();env['PYTEST_DISABLE_PLUGIN_AUTOLOAD']='1';env['PYTHONDONTWRITEBYTECODE']='1';env['PYTHONUTF8']='1'
    command_text='& '+ ' '.join("'"+s.replace("'","''")+"'" for s in cmd)
    offline_command='& '+ ' '.join("'"+s.replace("'","''")+"'" for s in [sys.executable,'-B',str(HERE/'scripts/offline_validate.py'),'--output',str(out/'offline')])
    commands={'working_directory':str(ROOT),'pytest':cmd,'pytest_powershell':command_text,
        'offline_validation_reproduction_powershell':offline_command,
        'actual_execution':'pytest executed as subprocess; offline_validate.validate called directly by this runner',
        'environment_overrides':{k:env[k] for k in ['PYTEST_DISABLE_PLUGIN_AUTOLOAD','PYTHONDONTWRITEBYTECODE','PYTHONUTF8']}}
    (out/'commands.json').write_text(json.dumps(commands,indent=2),encoding='utf-8')
    cp=subprocess.run(cmd,cwd=ROOT,env=env,capture_output=True,text=True,encoding='utf-8',errors='replace')
    (out/'pytest_stdout.txt').write_text(cp.stdout,encoding='utf-8')
    (out/'pytest_stderr.txt').write_text(cp.stderr,encoding='utf-8')
    report=validate(out/'offline')
    after=inventory()
    changes={'changed':[p for p in before.keys()&after.keys() if before[p]!=after[p]],
             'deleted':sorted(before.keys()-after.keys()),'added_outside_validation':sorted(after.keys()-before.keys()),
             'protected_original_files':len(before),'unchanged':before==after}
    (out/'original_files_after.json').write_text(json.dumps(after,ensure_ascii=False,indent=2),encoding='utf-8')
    (out/'preservation_check.json').write_text(json.dumps(changes,indent=2),encoding='utf-8')
    unit={'passed':0,'failed':0,'skipped':0,'errors':0};failures=[]
    xml=out/'unit_test_results.xml'
    if xml.exists():
        for case in ET.parse(xml).getroot().iter('testcase'):
            fail=case.find('failure');error=case.find('error');skip=case.find('skipped')
            state='failed' if fail is not None else 'errors' if error is not None else 'skipped' if skip is not None else 'passed'
            unit[state]+=1
            if state in {'failed','errors'}:
                element=fail if fail is not None else error
                failures.append({'test':case.attrib.get('classname','')+'::'+case.attrib['name'],
                    'message':element.attrib.get('message',''),'traceback':element.text})
    else:unit['errors']+=1
    result={'evidence_class':'NEW_RETROSPECTIVE_RESUBMISSION_VALIDATION','unit_tests':unit,
            'pytest_exit_code':cp.returncode,'unit_failures':failures,
            'offline_check_counts':dict(__import__('collections').Counter(c['status'] for c in report['checks'])),
            'preservation':changes,'completed_at_utc':datetime.now(timezone.utc).isoformat(),
            'result_directory':str(out),'commands':commands,
            'production_changes':'NONE','historical_result_changes':'NONE'}
    (out/'execution_summary.json').write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8')
    (HERE/'latest_run.txt').write_text(str(out)+'\n',encoding='utf-8')
    source_manifest={p.relative_to(HERE).as_posix():sha256(p) for p in HERE.rglob('*.py') if not p.is_relative_to(HERE/'results')}
    (out/'validation_code_sha256.json').write_text(json.dumps(source_manifest,indent=2),encoding='utf-8')
    counts=unit
    lines=['# Retrospective resubmission validation execution','',
        'This is new validation of existing code and saved data. It was performed after the original experiments.','',
        f"Executed {environment['execution_started_asia_shanghai']} (Asia/Shanghai).",'',
        f"Unit tests: **{counts['passed']} passed, {counts['failed']} failed, {counts['skipped']} skipped, {counts['errors']} errors**.",
        f"Pytest exit code: {cp.returncode}. Original-code test outcomes.",
        f"Original-file preservation: **{changes['unchanged']}**, {len(before)} original files hashed before and after.",'',
        '## Offline check results','',
        '| Check | Outcome |','|---|---|']
    lines += [f"| {c['check']} | {c['status']} |" for c in report['checks']]
    lines += ['', '## Unit failures','']
    lines += [f"- `{f['test']}`: {f['message'].splitlines()[0]}" for f in failures]
    lines += ['', '## Limits and interpretation','',
        '- Safety-marked tests specify proposed robustness expectations. They do not imply those requirements were promised or tested historically.',
        '- Kubernetes SDK is missing; only the project wrapper against explicit SDK mocks was executed. Real SDK/server integration is unverified.',
        '- No services or workloads were started; no network access was needed.',
        '- Per-run numerical comparisons are in offline/run_metric_comparisons.csv; RPS evidence is in offline/rps_discrepancy_all60.csv.',
        '- Full decision mismatches, recovery records and limitations are in offline/offline_results.json.',
        '- New test data under pytest_temp is synthetic and is not experimental evidence.',
        '- Exact commands, runtime/package versions and source hashes are saved alongside this report.','']
    (out/'execution_report.md').write_text('\n'.join(lines),encoding='utf-8')
    print(json.dumps({k:v for k,v in result.items() if k not in {'unit_failures','commands'}},indent=2))
    return 0 if cp.returncode==0 and changes['unchanged'] and not any(c['status']=='FAIL' for c in report['checks']) else 1


if __name__=='__main__':raise SystemExit(main())
