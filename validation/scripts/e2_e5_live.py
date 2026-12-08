"""One bounded G30 integration trace in a unique disposable namespace."""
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
metrics=WorkloadMetrics(PrometheusClient(prom),ns,"workload-cloud",ns)
# Verify that the clone has its own tier and Prometheus can see this target before enabling control.
for i in range(15):
    reply=requests.get(work,params={"n":3000},timeout=4);reply.raise_for_status()
    assert reply.json()["tier"]==ns
    samples=metrics.sample()
    if samples.rps_per_pod is not None and samples.cpu_60s is not None and samples.lat95_30s_ms is not None:break
    time.sleep(6)
else:raise RuntimeError("Isolated workload metrics were not observable within preflight.")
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
def stimulus():
    global relay
    try:
        emit(stage="preconditioning_5m");time.sleep(302)
        for rate,n,duration in [(1,3000,20),(4,20000,30),(12,70000,65)]:
            emit(stage="load",rate_cap=rate,n=n,duration=duration)
            end=time.monotonic()+duration;codes={}
            while time.monotonic()<end:
                t=time.monotonic()
                try:code=str(requests.get(work,params={"n":n},timeout=4).status_code)
                except requests.RequestException as e:code=type(e).__name__
                codes[code]=codes.get(code,0)+1
                time.sleep(max(0,1/rate-(time.monotonic()-t)))
            emit(workload_responses=codes)
        emit(stage="low_load_6m")
        for i in range(73):
            req=requests.get(work,params={"n":3000},timeout=4); req.raise_for_status()
            time.sleep(5)
        # Verify the healthy local path, close just this private listener, then reopen it.
        url="http://127.0.0.1:19090/api/v1/query"
        def healthy():
            r=requests.get(url,params={"query":"vector(1)"},timeout=5);r.raise_for_status()
            assert r.json()["data"]["result"][0]["value"][1]=="1"
        healthy();relay.shutdown();relay.server_close();emit(stage="E5_disconnected")
        try:time.sleep(42)
        finally:relay=open_relay()
        healthy();emit(stage="E5_reconnected");time.sleep(45)
    except Exception as exc:emit(stimulus_error=repr(exc))
    finally:os.kill(os.getpid(),signal.SIGTERM)
threading.Thread(target=stimulus,daemon=True).start()
main(["run","--policy",str(local),"--interval","10","--prometheus-url","http://127.0.0.1:19090"])
'''

out=Path(__file__).resolve().parents[1]/'results/2026-11-16'
root=Path(__file__).resolve().parents[2]
ns="smoke-g30-"+uuid.uuid4().hex[:10]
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
    record(expectations={"E2":"higher request, spec/status/ready observed","E3":"lower desired, CPU < .45, smoothed p95 <150, at most one down, 180s directional cooldown","E4":"1..6 submitted targets, same-direction cooldown 30/180; unreachable boundaries inconclusive","E5":"proposed hold during complete loss, plus regained readings; no action at floor alone cannot establish downscale protection"},controller_payload=INNER)
    # Create a unique namespace for this run.
    meta=json.loads(k("create","-f","-","-o","json",obj={"apiVersion":"v1","kind":"Namespace","metadata":{"name":ns,"labels":{"validation-run":ns}}}))
    uid=meta["metadata"]["uid"]
    spec=dep["spec"];spec["replicas"]=1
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
    create("rbac.authorization.k8s.io/v1","Role","probe",rules=[{"apiGroups":["apps"],"resources":["deployments/scale"],"resourceNames":["workload-cloud"],"verbs":["get","patch"]}])
    create("rbac.authorization.k8s.io/v1","RoleBinding","probe",subjects=[{"kind":"ServiceAccount","name":"probe","namespace":ns}],roleRef={"apiGroup":"rbac.authorization.k8s.io","kind":"Role","name":"probe"})
    ready=False
    for _ in range(18):
        if get(ns,"deployment","workload-cloud")["status"].get("readyReplicas")==1:ready=True;break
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
    create("v1","Pod","probe",spec=podspec)
    print("Watching E2-E5 (approximately 15-19 minutes):",ns,flush=True)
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
        except Exception as exc:record(cleanup_error=repr(exc));print("Check cleanup of:",ns)
    print("Evidence:",log,flush=True)
