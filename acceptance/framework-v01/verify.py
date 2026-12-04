"""Independently reconcile raw client, engine, dashboard and Job records from one deployment."""
import json,re,sys
from pathlib import Path
from statistics import median
d=Path(__file__).resolve().parent
def check(condition,message):
    if not condition:raise ValueError(message)
def verify(path, *, mechanisms_only=False):
    job=json.loads((path/"job.json").read_text())
    if not mechanisms_only:
        check(job["status"]=="SUCCEEDED","outer job has not completed successfully")
    rows=list(map(json.loads,(path/"events.jsonl").read_text().splitlines()))
    log=(path/"ray.log").read_text()
    def events(k):return [r for r in rows if r["event"]==k]
    def one(k):
        r,=events(k)
        return r
    ident=one("identity")
    app=ident["application"]
    logical=ident["app"]
    deployment=ident["deployment"]
    check({r["app"] for r in rows}=={logical} and app.startswith(logical+"-"),"application identity")
    check(len(ident["jobs"])==4 and len(set(ident["jobs"].values()))==4,"job identities")
    ready=events("ready")
    check(all(r["observed"]["executor"]=="ray" and r["observed"]["ready"] and r["observed"]["job_id"]==r["job"] for r in ready),"actual Ray lifecycle")
    check({r["observed"]["type"] for r in ready}=={"ray-serve-llm","request-throttling-managed","serve-kv","instance-serve-scaling"},"installed Mods")
    queued=one("queued");admit=one("admission")
    held,=[r for r in events("chat") if r["request"]=="held-0"]
    check(queued["snapshot"]["state"]["phase"]=="inactive" and admit["readback"]["state"]["phase"]=="active" and held["start"]<=queued["unix"]<held["end"],"held request")
    samples=events("cache_sample")
    check([s["index"] for s in samples]==list(range(4)),"cache samples")
    deltas=[]
    for s in samples:
        h="vllm:prefix_cache_hits_total";q="vllm:prefix_cache_queries_total"
        hit=s["after"].get(h,0)-s["before"].get(h,0)
        check(s["after"][q]>s["before"].get(q,0) and hit==s["hits"],"engine counters")
        deltas.append(hit)
    reset=one("reset")
    check(samples[1]["unix"]<reset["unix"]<samples[2]["unix"] and deltas[1]>=128 and deltas[2]<deltas[1]/4 and deltas[3]>=128,"warm-reset-cold-warm")
    check(reset["receipt"]["result"]["status"]=="ENGINE_RETURNED" and reset["readback"]["state"]["revision"]==1,"reset receipt")
    caps=events("capacity")
    check([r["readback"]["ready"] for r in caps]==[2,4,1],"ready replica progression")
    for r in caps:
        snapshot=r["readback"]
        check(snapshot["application"]==app and snapshot["deployment"]==deployment and snapshot["target"]==snapshot["ready"] and
              r["receipt"]["result"]["status"]=="ACCEPTED" and r["receipt"]["result"]["target"]==snapshot["target"],"capacity account")
    for action in [admit,reset,*caps]:
        receipt=action["receipt"]
        check(receipt["schema"]=="ride.action-result/v1" and receipt["owner_uid"] and receipt["resource_version"]!=receipt["before_resource_version"],"shared action result contract")
    # The direct LLMServer ingress logs HTTP (and some versions additionally log CALL chat).
    ids={r["replica_id"] for r in caps[1]["readback"]["replicas"] if r["state"]=="RUNNING"}
    observation=one("distribution")
    edge_ids={q["request"] for client in observation["clients"] for q in client["responses"] if q["usage"]["completion_tokens"]>0}
    check(len(edge_ids)==16 and len({client["node"] for client in observation["clients"]})==4,"four client nodes")
    hits={}
    per_node_logs=[line for server in observation["servers"] for line in server["logs"]]
    replica_file = path / "replica-access.json"
    if replica_file.exists():
        servers = json.loads(replica_file.read_text())["servers"]
        per_node_logs.extend(line for server in servers for line in server["logs"])
    for line in log.splitlines()+per_node_logs:
        m=re.search(re.escape(app+"_"+deployment)+r" (\w+) (four-\d+|edge-\d+-\d+) -- (?:POST \S+ 200|CALL chat OK)",line)
        if m:hits.setdefault(m[1],set()).add(m[2])
    check(set(hits)==ids and len(ids)==4,"four replicas served actual requests")
    counts = {replica: {"head": sum(q.startswith("four-") for q in requests),
                        "distributed": len(requests & edge_ids)} for replica, requests in hits.items()}
    requested = edge_ids | {f"four-{i}" for i in range(32)}
    check(set.union(*hits.values()) == requested and sum(map(len, hits.values())) == 48,
          "each completed request must match exactly one model replica")
    chats=events("chat")
    check(len({r["request"] for r in chats})==len(chats) and all(r["usage"]["completion_tokens"]>0 for r in chats),"unique real generations")
    exits=events("mod_exit")
    check([r["status"] for r in exits]==["FAILED","STOPPED","STOPPED"],"fail and stop isolation")
    for r in exits:
        check(any(c["request"]=="after-"+r["resource"] and c["start"]>=r["unix"] for c in chats),"model availability after mod exit")
        check(len({x["job"] for x in ready if x["resource"]==r["resource"]})==2,"distinct restart Job")
    base = dict(run=path.name, application=app, cluster=ident["cluster"], nodes=ident["nodes"],
                mod_jobs=ident["jobs"], hits=deltas, distribution=counts, action_count=5)
    if mechanisms_only:
        return base
    soak=events("soak")
    gap=max(b["unix"]-a["unix"] for a,b in zip(soak,soak[1:]))
    first_start=min(c["start"] for c in chats if c["program"]=="soak-0")
    duration=soak[-1]["unix"]-first_start
    check(duration>=3600 and gap<=90 and [r["step"] for r in soak]==list(range(len(soak))),"continuous 60-minute window")
    for r in soak:
        turns=[c for c in chats if c["program"]=="soak-"+str(r["step"])]
        check(len(turns)==3,"three program rounds")
        check(all(c["endpoint"]==held["endpoint"] for c in turns) and all(b["start"]-a["end"]>=.95 for a,b in zip(turns,turns[1:])),"request mod and asynchronous Act intervals")
        check(len(r["checks"])==3 and all(r["checks"].values()) and r["jobs"]==soak[0]["jobs"] and r["ready"]==1,"stable jobs and target")
    independent = path/"independent-readback.json"
    if independent.exists():
        observed = json.loads(independent.read_text())
        current = {name: r["job_id"] for name, r in observed["resources"].items()
                   if r["ready"] and r["job_status"] == "RUNNING"}
        check(current == soak[0]["jobs"] and first_start <= observed["unix"] <= soak[-1]["unix"],
              "independent live observer must see the same four Jobs during the soak")
        check({m["id"] for m in observed["catalog"]["data"]} == {"qwen"}, "live model catalog")
    removal=one("removed")
    check(not events("failure") and removal["apps"]==[] and removal["available"]==4,"clean removal and resources")
    return dict(**base,executed_chats=len(chats)+len(edge_ids),soak_output_tokens=sum(c["usage"]["completion_tokens"] for c in chats if str(c["program"]).startswith("soak-")),soak_seconds=duration,
                soak_programs=len(soak),max_heartbeat_gap_s=gap,removed=removal)
if __name__=="__main__":
    path=d/sys.argv[1];out=verify(path)
    (path/"audit.json").write_text(json.dumps(out,indent=2)+"\n")
    print(json.dumps(out,indent=2))
