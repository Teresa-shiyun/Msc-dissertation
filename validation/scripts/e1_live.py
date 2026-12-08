"""E1 only. Run from a Windows terminal that can reach kind-cloud-edge."""
import json
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

PAYLOAD = r'''
import json, time, requests, kubernetes, hashlib, inspect
from dataclasses import asdict
from kubernetes import client, config
from orchestration_agent.metrics_client import PrometheusClient, WorkloadMetrics
from requests.adapters import HTTPAdapter
from urllib.parse import parse_qs, urlsplit

def emit(**items):
    print(json.dumps(dict(epoch=time.time(), **items)), flush=True)

config.load_incluster_config()
api = client.AppsV1Api()
scale = api.read_namespaced_deployment_scale("workload-cloud","workload",_request_timeout=6)
emit(sdk=kubernetes.__version__, deployment=scale.metadata.name, spec=scale.spec.replicas,
     status=scale.status.replicas, metrics_module_sha256=hashlib.sha256(open(inspect.getfile(WorkloadMetrics),"rb").read()).hexdigest())
prom="http://kube-prom-stack-prometheus.monitoring.svc:9090"
# Observe responses from the deployed client's actual HTTP transport without replacing the data.
send=HTTPAdapter.send
def observed(self, request, **kw):
    response=send(self,request,**kw)
    if "/api/v1/query?" in request.url:
        emit(phase=phase, query=parse_qs(urlsplit(request.url).query).get("query"), http=response.status_code, body=response.text)
    return response
HTTPAdapter.send=observed
metrics=WorkloadMetrics(PrometheusClient(prom), "workload", "workload-cloud", "cloud")
phase="baseline"
emit(phase=phase, parsed=asdict(metrics.sample()))
for i in range(75):
    start=time.monotonic()
    res=requests.get("http://workload-cloud.workload.svc/work",params={"n":3000},timeout=4)
    emit(phase="traffic", request=i+1, http=res.status_code)
    res.raise_for_status()
    if i in (29,59,74):
        phase="load_"+str(i+1)
        emit(phase=phase, parsed=asdict(metrics.sample()))
    time.sleep(max(0,1-(time.monotonic()-start)))
'''

def utc():
    return datetime.now(timezone.utc).isoformat()

name = "e1-probe-" + uuid.uuid4().hex[:12]
out = Path(__file__).resolve().parents[1] / "results/2026-11-16" / (name + ".json")
evidence = {"pod": name, "started": utc(), "calls": [], "scenario": "E1", "outcome": "inconclusive"}

def call(*args, body=None, required=True):
    cmd = ["kubectl", "--context", "kind-cloud-edge", "--request-timeout=10s", *args]
    entry = {"time": utc(), "command": cmd}
    evidence["calls"].append(entry)
    p = subprocess.run(cmd, input=body, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=20)
    entry.update(exit=p.returncode, stdout=p.stdout, stderr=p.stderr)
    if required and p.returncode:
        raise RuntimeError(p.stderr.strip() or str(cmd))
    return p.stdout

owned=False
try:
    def get(ns,kind,name=None):
        return json.loads(call("-n",ns,"get",kind,*([name] if name else []),"-o","json"))
    dep=get("tools","deploy","orchestration-agent")
    cloud=get("workload","deploy","workload-cloud")
    hpa=get("workload","hpa")
    if (dep["spec"].get("replicas",1) or dep.get("status",{}).get("replicas",0)
        or cloud["status"].get("readyReplicas",0)<1 or any(h["spec"]["scaleTargetRef"]["name"]=="workload-cloud" for h in hpa["items"])):
        raise RuntimeError("Expected idle agent, ready cloud deployment and no HPA targeting it.")
    spec=dep["spec"]["template"]["spec"]
    image=next(c["image"] for c in spec["containers"] if c["name"]=="agent")
    pod={"apiVersion":"v1","kind":"Pod","metadata":{"name":name,"namespace":"tools","labels":{"validation-run":name}},
         "spec":{"serviceAccountName":spec["serviceAccountName"],"restartPolicy":"Never","activeDeadlineSeconds":240,
                 "tolerations":spec.get("tolerations",[]),"containers":[{"name":"probe","image":image,"imagePullPolicy":"Never",
                 "command":["python","-u","-c",PAYLOAD]}]}}
    evidence["probe_spec"]=pod
    call("create","-f","-",body=json.dumps(pod))
    owned=True
    print("E1 running. Evidence:",out,flush=True)
    deadline=time.monotonic()+250
    while time.monotonic()<deadline:
        pod_state=json.loads(call("-n","tools","get","pod",name,"-o","jsonpath={.status}"))
        if pod_state.get("phase") in ("Succeeded","Failed"):
            break
        if any(c.get("state",{}).get("waiting",{}).get("reason") in ("ErrImageNeverPull","CreateContainerConfigError") for c in pod_state.get("containerStatuses",[])):
            break
        time.sleep(5)
    logs=call("-n","tools","logs",name,required=False)
    evidence["observed_phase"]=pod_state.get("phase")
    print("Pod:",pod_state.get("phase"),"| review raw queries, parsed samples and request log")
except Exception as exc:
    evidence["error"]=repr(exc)
    print("E1:",exc)
finally:
    if owned:
        try:
            call("-n","tools","delete","pod",name,"--wait=false")
        except Exception as exc:
            evidence["cleanup_error"]=repr(exc)
    evidence["finished"]=utc()
    evidence["outcome_note"]="Provisional until the raw responses and scenario conditions are reviewed."
    out.write_text(json.dumps(evidence,indent=2,ensure_ascii=False),encoding="utf-8")
    print("Evidence:",out,flush=True)
