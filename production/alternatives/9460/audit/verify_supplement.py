"""Independently verify exclusive queued-generation, scoped alert clearance and true native conflict."""
import argparse
import hashlib
import json
from pathlib import Path


def require(v,msg):
    if not v:raise ValueError(msg)


def check_reports(root):
    def get(rel):
        p=root/rel;raw=p.read_bytes()
        require(hashlib.sha256(raw).hexdigest()==manifest["sha256"][rel],"invalid "+rel)
        return json.loads(raw)
    manifest=json.loads((root/"manifest.json").read_bytes())
    def admission(key):return get("single-program/"+key+".json")
    def native(key):return get("native-writer/"+key+".json")
    checks={}
    def gate(name,fn):
        try:checks[name]=dict(status="PASS",**fn())
        except (OSError,ValueError,KeyError,TypeError,IndexError) as e:checks[name]=dict(status="FAIL",reason=str(e))
    def named():
        i,q,activation,r,release=(admission(n) for n in ("initial","queued","activate","generation","released"))
        target=manifest["model_job"];a=activation["receipt"]
        require(i["counts"]==release["counts"] and not any(i["counts"].values()) and i["phase"]=="inactive","incomplete idle boundaries")
        require(q["counts"]==dict(active_requests=0,waiting_requests=1,active_programs=0,unknown_requests=0) and
                not q["received_content"] and r["submitted_unix"]<=q["unix"]<=a["recorded_at"]<=r["first_token_unix"]<=r["completed_unix"],
                "no unique wait followed by the accepted action")
        worker,=q["engine"]["workers"]
        gauges=worker["values"]
        require(q["engine"]["target"]==1 and worker["worker_id"] and worker["actor_id"] and
                q["unix"]<=gauges["ray_ride_vllm_sampled_at_seconds"]<=q["observed_unix"]<=a["recorded_at"] and
                gauges["ray_ride_vllm_num_requests_running"]==gauges["ray_ride_vllm_num_requests_waiting"]==0,
                "queued request lacks a fresh idle engine sample before commit")
        pid=r["program_id"];require(pid==i["program_id"]==q["program_id"]==release["receipt"]["program_id"] and
               release["receipt"]["released"] and a["object"]["uid"]==target and activation["after"]["state"]["job_id"]==target and
               r["done"] and r["finish_reason"] and r["text"] and min(r["usage"]["completion_tokens"],r["usage"]["prompt_tokens"])>0 and
               r["sse_id"]=="chatcmpl-"+r["response_request_id"],"generation/ack or stable identities missing")
        return dict(program_id=pid,operation_id=a["operation_id"],generation=r["sse_id"],queued=q["unix"],action_commit=a["recorded_at"],ttft_seconds=r["first_token_unix"]-r["submitted_unix"])
    def identities():
        r=admission("program-inspector")
        expected={admission("fixture/"+role+"-job")["job_id"] for role in ("kv","request","instance")}
        replicas=[rep for dep in r["deployments"].values() for rep in dep["replicas"]]
        require(expected|{manifest["model_job"]}=={j["job_id"] for j in r["jobs"]} and all(j["ready"] for j in r["jobs"])
                and r["application"]==manifest["application"] and not r["alerts"],"wrong model or health")
        require({x["node_id"] for x in replicas}=={d["node_id"] for d in r["resources"]} and all(d["capacity"]["NPU"]==1 for d in r["resources"])
                and len({rep["actor_id"] for rep in replicas})==2 and all(rep["replica_id"] for rep in replicas),"resource or replica identity missing")
        require([p["program_id"] for p in r["program_objects"]]==[admission("generation")["program_id"]] and
                r["request_actions"][0]["operation_id"]==admission("activate")["receipt"]["operation_id"],"wrong or missing Program/action")
        return dict(program=r["program_objects"][0],resources=r["resources"],jobs=sorted(expected))
    def alerts():
        crash,restored,down,up=(admission(k) for k in ("failed-kv-inspector","restored-kv-inspector","unavailable-request-inspector","restored-request-inspector"))
        def issues(row):return {(e["alert"],e["resource"]) for e in row["alerts"]}
        kv=admission("fixture/kv-job");request=admission("fixture/request-job")
        k2=admission("fixture/kv-restarted-job");r2=admission("fixture/request-restarted-job")
        require(k2["previous"]==kv["job_id"] and r2["previous"]==request["job_id"],"replacement not bound")
        require(any(j["job_id"]==kv["job_id"] and j["job_status"]=="FAILED" for j in crash["jobs"]) and
                ("job_unready",kv["id"]) in issues(crash) and ("telemetry_unavailable","programs") in issues(down)
                and ("job_unready",request["id"]) in issues(down) and not issues(restored) and not issues(up),"alert or clearance missing")
        require(any(j["job_id"]==k2["job_id"] and j["ready"] for j in restored["jobs"]) and
                any(j["job_id"]==r2["job_id"] and j["ready"] for j in up["jobs"]),"owner/epoch recovery missing")
        require(all(s["application"]==manifest["application"] for s in (crash,restored,down,up)),"application drift")
        return dict(kv_failed=kv["job_id"],kv_recovered=k2["job_id"],request_unavailable=request["job_id"],request_recovered=r2["job_id"])
    def native_check():
        before,after,rejected,done=(native(n) for n in ("before","after","rejected","cleanup"))
        require(before==after and before["target"]==len(before["replicas"])==1 and before["external_writer"] is False
                and (before["native"]["min_replicas"],before["native"]["max_replicas"])==(1,2),"native policy or replica changed")
        require(rejected["error"]=="Conflicting capacity writer" and rejected["application"]==before["application"]==done["retired_application"]
                and rejected["model_job"]==done["retired_job"] and done["neighbor_model_job"]==manifest["model_job"] and done["available_npu"]==2,
                "weak rejection or incomplete targeted release")
        responses=[native(n) for n in ("before-chat","after-chat")]
        require(len({x["id"] for x in responses})==2 and all(x["usage"]["completion_tokens"] and x["output"] for x in responses),"no live generates")
        return dict(application=before["application"],native=before["native"],rejected=rejected["error"],retired_job=done["retired_job"])
    for name,fn in (("P4.1",named),("P7.1",identities),("P7.controller-and-telemetry-alerts",alerts),("P1.native-autoscaling-conflict",native_check)):
        gate(name,fn)
    return dict(model_job=manifest["model_job"],application=manifest["application"],checks=checks)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("output",type=Path);a=p.parse_args();out=check_reports(a.output)
    print(json.dumps(out,indent=2))
    raise SystemExit(0 if all(s["status"]=="PASS" for s in out["checks"].values()) else 2)
