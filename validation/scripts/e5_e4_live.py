"""Targeted multi-replica outage and upper-bound observation in one disposable namespace."""
import re
import base64
import hashlib
import json
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

INNER = r'''
import hashlib,json,os,signal,threading,time
from pathlib import Path
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import requests,yaml,kubernetes
from kubernetes import client,config
from orchestration_agent.main import main
from orchestration_agent.metrics_client import WorkloadMetrics,PrometheusClient
ns=os.environ["TEST_NS"]
prom="http://kube-prom-stack-prometheus.monitoring.svc:9090"
def emit(**v):print(json.dumps(dict(epoch=time.time(),**v)),flush=True)
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
policy=Path("/validation-input/ablation_g30.yaml")
p=yaml.safe_load(policy.read_text());model=policy.parent/p["model_path"]
for path,key in [(policy,"POLICY_SHA"),(model,"MODEL_SHA")]:
    bundled=Path("/app/policies")/path.name
    actual=digest(path)
    emit(file=path.name,mounted_sha256=actual,expected_sha256=os.environ[key],
         image_sha256=digest(bundled) if bundled.is_file() else None)
    if actual!=os.environ[key]:raise ValueError("Mounted validation input hash mismatch: "+path.name)
p["target"].update(namespace=ns,tier=ns)
assert p["target"]["deployment"]=="workload-cloud"
p["model_path"]=str(model)
local=Path("/tmp/smoke-policy.yaml");local.write_text(yaml.safe_dump(p))
config.load_incluster_config(); api=client.AppsV1Api()
scale=api.read_namespaced_deployment_scale("workload-cloud",ns,_request_timeout=5)
emit(config=p,model_sha=digest(model),policy_sha=digest(policy),sdk=kubernetes.__version__,initial=scale.spec.replicas)
work="http://workload-cloud/work"
# Populate all query windows using a single low-rate client, before G30 starts.
from dataclasses import asdict
import math
stop_load=threading.Event()
stimulation={"n":3000}
def send_work():
    while not stop_load.is_set():
        n=stimulation["n"]
        try:
            response=requests.get(work,params={"n":n},timeout=3)
            response.raise_for_status()
            value=response.json()
            if value.get("tier")!=ns:raise ValueError("Unexpected workload tier")
            emit(work_n=n,pod=value.get("pod"),status=response.status_code)
        except Exception as exc:
            emit(work_error=repr(exc))
            stop_load.set()
            return
        stop_load.wait(2.0)
threading.Thread(target=send_work,daemon=True).start()
class Relay(BaseHTTPRequestHandler):
    def do_GET(self):
        try:
            r=requests.get(prom+self.path,timeout=4)
            self.send_response(r.status_code);self.end_headers();self.wfile.write(r.content)
            emit(prom_query=self.path,http=r.status_code,raw=r.text)
        except requests.RequestException as e:self.send_error(502,str(e))
    def log_message(self,*args):pass
def open_relay():
    server=ThreadingHTTPServer(("127.0.0.1",19090),Relay)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    return server
relay=open_relay()
patch=client.AppsV1Api.patch_namespaced_deployment_scale
def observed(self,name,namespace,body,**kw):
    assert name=="workload-cloud" and namespace==ns
    emit(patch_request=body,target=name,namespace=namespace)
    res=patch(self,name,namespace,body,**kw)
    emit(patch_response=res.spec.replicas,rv=res.metadata.resource_version)
    return res
client.AppsV1Api.patch_namespaced_deployment_scale=observed
url="http://127.0.0.1:19090"
metrics=WorkloadMetrics(PrometheusClient(url),ns,"workload-cloud",ns)
def finite(inputs):
    return all(v is not None and math.isfinite(v) for v in inputs.values())
def snapshot(stage):
    d=api.read_namespaced_deployment("workload-cloud",ns,_request_timeout=5)
    counts=(d.spec.replicas,d.status.replicas,d.status.ready_replicas)
    emit(stage=stage,counts=counts)
    return counts
emit(stage="warmup",seconds=305)
if stop_load.wait(305):raise RuntimeError("Preconditioning request failed")
inputs=asdict(metrics.sample())
emit(before_inputs=inputs)
if not finite(inputs) or snapshot("initial_ready")!=(3,3,3):
    raise RuntimeError("Three ready replicas and six finite baseline inputs required")
event_file=Path("/tmp/g30-observations.jsonl")
def events():
    if not event_file.is_file():return []
    lines=event_file.read_bytes().split(b"\n")[:-1]
    return [json.loads(line) for line in lines if line]
def watch():
    global relay
    try:
        end=time.monotonic()+70
        while time.monotonic()<end:
            data=events()
            if data and finite(data[-1]["inputs"]):
                counts=snapshot("before_outage")
                if counts[0]==counts[1]==counts[2] and counts[0]>=2:break
            time.sleep(0.5)
        else:raise RuntimeError("No healthy controller decision with at least two ready replicas")
        relay.shutdown();relay.server_close()
        emit(stage="outage_begin")
        try:time.sleep(205)
        finally:
            relay=open_relay()
            emit(stage="outage_end")
        end=time.monotonic()+50
        while time.monotonic()<end:
            data=events()
            if any(all(x is None for x in e["inputs"].values()) for e in data) and finite(data[-1]["inputs"]):break
            time.sleep(1)
        else:raise RuntimeError("No finite controller cycle following full monitoring loss")
        snapshot("recovered")
        if os.environ["TRY_BOUND"]!="1":
            emit(stage="upper_bound_skipped",reason="node headroom unconfirmed or insufficient")
            return
        # One in-flight /work request at a time, spaced by >=2s. Original p95 guard
        # can yield current+1 at six replicas. End as soon as this is observed.
        emit(stage="upper_bound_begin",n=450000,max_seconds=220)
        start=len(events())
        stimulation["n"]=450000
        end=time.monotonic()+220
        while time.monotonic()<end and not stop_load.is_set():
            if any(e.get("guarded_desired_replicas",0)>6 for e in events()[start:]):
                emit(stage="upper_candidate_seen")
                time.sleep(9)
                break
            time.sleep(2)
        snapshot("upper_bound_end")
    except Exception as exc:emit(observation_error=repr(exc))
    finally:
        stop_load.set()
        os.kill(os.getpid(),signal.SIGTERM)
threading.Thread(target=watch,daemon=True).start()
main(["run","--policy",str(local),"--interval","10","--prometheus-url",url,"--log-file",str(event_file)])

'''

out=Path(__file__).resolve().parents[1]/'results/2026-11-16'
root=Path(__file__).resolve().parents[2]
ns="e5-e4-"+uuid.uuid4().hex[:10]
log=out/(ns+".jsonl")
def record(**data):
    with log.open("a",encoding="utf8") as f:
        f.write(json.dumps(dict(utc=datetime.now(timezone.utc).isoformat(),**data),ensure_ascii=False)+"\n")
def k(*args,obj=None):
    cmd=["kubectl","--context","kind-cloud-edge","--request-timeout=12s",*args]
    r=subprocess.run(cmd,input=json.dumps(obj) if obj else None,capture_output=True,text=True,encoding="utf8",errors="replace",timeout=25)
    record(command=cmd,input=obj,exit=r.returncode,stdout=r.stdout,stderr=r.stderr)
    if r.returncode:raise RuntimeError(r.stderr.strip())
    return r.stdout
def get(space,kind,name):return json.loads(k("-n",space,"get",kind,name,"-o","json"))
def create(api,kind,name,**fields):
    return k("create","-f","-","-o","name",obj=dict(apiVersion=api,kind=kind,metadata={"name":name,"namespace":ns},**fields))
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
uid=None
try:
    dep=get("workload","deployment","workload-cloud")
    agent=get("tools","deployment","orchestration-agent")["spec"]["template"]["spec"]
    sm=get("workload","servicemonitor","workload")
    pol=root/"agent/policies/ablation_g30.yaml"
    k("version","-o","json")
    # Check resources before the optional six-replica stage.
    try_bound=False
    try:
        nodes=json.loads(k("get","nodes","-l","tier=cloud","-o","json"))["items"]
        assert len(nodes)==1
        node=nodes[0]
        conditions={c["type"]:c["status"] for c in node["status"]["conditions"]}
        assert conditions["Ready"]=="True" and all(conditions[key]=="False" for key in ("MemoryPressure","DiskPressure","PIDPressure"))
        name=node["metadata"]["name"]
        def capacity(amount,unit):
            m=re.fullmatch(r"([0-9.]+)([A-Za-z]*)",amount)
            factors={"cpu":{"m":0.001,"":1,"n":1e-9,"u":1e-6},"memory":{"Ki":1/1024,"Mi":1,"Gi":1024,"":1/1048576}}
            return float(m[1])*factors[unit][m[2]]
        status=k("describe","node",name).split("Allocated resources:",1)[1]
        usage=json.loads(k("get","--raw","/apis/metrics.k8s.io/v1beta1/nodes/"+name))["usage"]
        for resource,buffer in [("cpu",1),("memory",512)]:
            alloc=capacity(node["status"]["allocatable"][resource],resource)
            used=capacity(usage[resource],resource)
            requests=dep["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"]
            reserved=capacity(re.search(r"^\s*"+resource+r"\s+(\S+)",status,re.M)[1],resource)
            extra=6*capacity(requests[resource],resource)
            if alloc-max(used,reserved)<extra+buffer:raise ValueError("insufficient spare "+resource)
        try_bound=True
    except Exception as exc:record(upper_bound_preflight=repr(exc))
    record(expectations={"E5":"proposed hold on complete loss above floor, observe beyond original 180s down cooldown, then regain six finite inputs; any outage down-patch fails proposed hold","E4":"at raw candidate >6, clamped target 6, no out-of-bounds submission or early repeat; no threshold crossing is inconclusive"},controller_payload=INNER,upper_stage_enabled=try_bound)
    # Create a unique namespace for this run.
    meta=json.loads(k("create","-f","-","-o","json",obj={"apiVersion":"v1","kind":"Namespace","metadata":{"name":ns,"labels":{"validation-run":ns}}}))
    uid=meta["metadata"]["uid"]
    spec=dep["spec"];spec["replicas"]=3
    spec["template"]["metadata"].pop("annotations",None)
    cs=spec["template"]["spec"]["containers"]
    assert len(cs)==1 and cs[0]["name"]=="workload"
    cs[0]["imagePullPolicy"]="Never"
    tier=next(e for e in cs[0]["env"] if e["name"]=="TIER");tier.pop("valueFrom",None);tier["value"]=ns
    create("apps/v1","Deployment","workload-cloud",spec=spec)
    svc={"apiVersion":"v1","kind":"Service","metadata":{"name":"workload-cloud","namespace":ns,"labels":{"smoke":ns}},
         "spec":{"selector":spec["selector"]["matchLabels"],"ports":[{"name":"http","port":80,"targetPort":"http"}]}}
    k("create","-f","-",obj=svc)
    monitor={"apiVersion":sm["apiVersion"],"kind":"ServiceMonitor","metadata":{"name":"smoke","namespace":ns,"labels":sm["metadata"]["labels"]},
             "spec":{"namespaceSelector":{"matchNames":[ns]},"selector":{"matchLabels":{"smoke":ns}},"endpoints":sm["spec"]["endpoints"]}}
    k("create","-f","-",obj=monitor)
    create("v1","ServiceAccount","probe")
    create("rbac.authorization.k8s.io/v1","Role","probe",rules=[{"apiGroups":["apps"],"resources":["deployments/scale"],"resourceNames":["workload-cloud"],"verbs":["get","patch"]},{"apiGroups":["apps"],"resources":["deployments"],"resourceNames":["workload-cloud"],"verbs":["get"]}])
    create("rbac.authorization.k8s.io/v1","RoleBinding","probe",subjects=[{"kind":"ServiceAccount","name":"probe","namespace":ns}],roleRef={"apiGroup":"rbac.authorization.k8s.io","kind":"Role","name":"probe"})
    ready=False
    for _ in range(18):
        if get(ns,"deployment","workload-cloud")["status"].get("readyReplicas")==3:ready=True;break
        time.sleep(5)
    if not ready:raise RuntimeError("Initial workload did not become ready within the observation window.")
    model_file=pol.parent/"ablation_guarded_margin110_model.json"
    create("v1","ConfigMap","g30-input",immutable=True,binaryData={
        f.name:base64.b64encode(f.read_bytes()).decode("ascii") for f in (pol,model_file)})
    podspec={"restartPolicy":"Never","activeDeadlineSeconds":1100,"serviceAccountName":"probe","tolerations":agent.get("tolerations",[]),
             "volumes":[{"name":"inputs","configMap":{"name":"g30-input"}}],
             "containers":[{"name":"probe","image":next(c["image"] for c in agent["containers"] if c["name"]=="agent"),"imagePullPolicy":"Never",
             "volumeMounts":[{"name":"inputs","mountPath":"/validation-input","readOnly":True}],
             "command":["python","-u","-c",INNER],"env":[{"name":"TEST_NS","value":ns},{"name":"POLICY_SHA","value":digest(pol)},{"name":"MODEL_SHA","value":digest(model_file)}]}]}
    assert not json.loads(k("-n",ns,"get","hpa","-o","json"))["items"]
    podspec["containers"][0]["env"].append({"name":"TRY_BOUND","value":"1" if try_bound else "0"})
    create("v1","Pod","probe",spec=podspec)
    print("Watching E5 and bounded E4 (approximately 10-15 minutes):",ns,flush=True)
    end=time.monotonic()+1120
    while time.monotonic()<end:
        k("-n",ns,"get","deploy","workload-cloud","-o","custom-columns=desired:.spec.replicas,current:.status.replicas,ready:.status.readyReplicas")
        k("-n",ns,"get","pods","-o","custom-columns=name:.metadata.name,uid:.metadata.uid,ready:.status.containerStatuses[*].ready,restarts:.status.containerStatuses[*].restartCount,phase:.status.phase")
        state=json.loads(k("-n",ns,"get","pod","probe","-o","jsonpath={.status}"))
        if state.get("phase") in ("Succeeded","Failed") or any(c.get("state",{}).get("waiting",{}).get("reason")=="ErrImageNeverPull" for c in state.get("containerStatuses",[])):break
        time.sleep(7)
except (Exception,KeyboardInterrupt) as exc:
    record(error=repr(exc));print("Smoke observation stopped:",exc)
finally:
    if uid:
        try:
            output=k("-n",ns,"logs","probe")
            if "Traceback (most recent call last)" in output:print(output[-1200:])
        except Exception as exc:record(log_error=repr(exc))
        try:
            owned=json.loads(k("get","namespace",ns,"-o","json"))["metadata"]
            if owned["uid"]==uid and owned["labels"].get("validation-run")==ns:
                k("delete","namespace",ns,"--wait=false")
                for _ in range(35):
                    if not k("get","namespace",ns,"--ignore-not-found","-o","name").strip():
                        record(cleanup="namespace absent");break
                    time.sleep(2)
                else:record(cleanup="deletion pending");print("Check namespace deletion:",ns)
        except Exception as exc:record(cleanup_error=repr(exc));print("Check cleanup of:",ns)
    print("Evidence:",log,flush=True)
