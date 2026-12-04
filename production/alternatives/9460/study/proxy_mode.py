"""Inspect the actual proxy process and initialized handle; change mode only on an empty private Serve."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import time
from bridge import HERE,check,current,get,read


def observed(actor):
    import inspect
    import os
    from pathlib import Path
    import hashlib
    import ray
    from ray.serve._private import default_impl
    from ray.serve._private.constants import RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING
    ctx=ray.get_runtime_context()
    return dict(actor_id=ctx.get_actor_id(),worker_id=ctx.get_worker_id(),node_id=ctx.get_node_id(),pid=os.getpid(),ray=ray.__version__,
                environment=os.environ.get("RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING"),constant=RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING,
                factory_sha256=hashlib.sha256(inspect.getsource(default_impl.get_proxy_handle).encode()).hexdigest(),
                handles=[dict(app=key.app_name,deployment=key.name,prefer_local=h.init_options._prefer_local_routing,
                              source=str(h.init_options._source)) for key,h in actor.proxy_router.handles.items() if h.is_initialized])


def attest(active,token,mode,application=None):
    import ray
    from ray.util.state import get_actor
    if __name__!="__main__":ray.cloudpickle.register_pickle_by_value(sys.modules[__name__])
    if not ray.is_initialized():ray.init(address=active["gcs"],ignore_reinit_error=True,logging_level="ERROR")
    check(ray.__version__=="2.60.0" and ray.get_runtime_context().gcs_address==active["gcs"],"different private cluster")
    details=get(active["dashboard"]+"/api/serve/applications/",token)
    actors=[(node,d) for node,d in details["proxies"].items() if d["status"]=="HEALTHY"]
    check(len(actors)==1,"expected HeadOnly private Serve proxy")
    node,d=actors[0]
    state=get_actor(d["actor_id"])
    check(state and state.state=="ALIVE" and state.ray_namespace=="serve" and state.node_id==node,"proxy state differs from Serve")
    handle=ray.get_actor(state.name,namespace=state.ray_namespace)
    check(handle._actor_id.hex()==d["actor_id"],"named proxy changed")
    row=ray.get(handle.__ray_call__.remote(observed),timeout=10)
    check(row["actor_id"]==d["actor_id"] and row["worker_id"]==d["worker_id"] and row["node_id"]==node and
          row["pid"]==state.pid and row["ray"]=="2.60.0" and row["environment"]==str(mode) and row["constant"]==bool(mode),"live proxy identity or setting differs")
    if application:
        match=[h for h in row["handles"] if h["app"]==application]
        check(len(match)==1 and match[0]["deployment"]=="OpenAiIngress" and match[0]["source"]=="DeploymentHandleSource.PROXY" and
              match[0]["prefer_local"]==bool(mode),"actual initialized application ingress handle uses another setting")
    return row


def configure(active,token,runtime,mode):
    from variant import idle
    idle(active,token,runtime)
    from ray import serve
    api=active["dashboard"]+"/api/serve/applications/"
    check(not get(api,token)["applications"],"dedicated Serve contains foreign applications")
    before=get(api,token)
    # Reusing a live Serve controller ignores newly requested controller_options.
    if before["proxies"]:
        try:
            matched=attest(active,token,mode)
        except ValueError:
            old=attest(active,token,1-mode)
        else:
            return dict(before=matched,after=matched,mode=mode)
        serve.shutdown()
        check(not get(api,token)["applications"],"private Serve stopped with an active application")
    else:old=None
    env={"RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING":str(mode),"RAY_SERVE_ENABLE_HA_PROXY":"0"}
    serve.start(proxy_location="HeadOnly",http_options=dict(host="127.0.0.1",port=18671,request_timeout_s=-1),
                controller_options={"runtime_env":{"env_vars":env}})
    deadline=time.monotonic()+90
    while True:
        view=get(api,token)
        check(not view["applications"],"another application appeared during the private proxy transition")
        ready=[row for row in view["proxies"].values() if row["status"]=="HEALTHY"]
        if ready and (not old or all(row["actor_id"]!=old["actor_id"] for row in ready)):
            break
        if time.monotonic()>=deadline:
            raise TimeoutError("new private Serve proxy did not become healthy in Dashboard")
        time.sleep(1)
    after=attest(active,token,mode)
    check(not old or old["actor_id"]!=after["actor_id"],"old proxy was reused")
    return dict(before=old,after=after,mode=mode)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--expected-run",required=True)
    p.add_argument("--mode",type=int,required=True,choices=(0,1));p.add_argument("--application")
    a=p.parse_args();active,token=current(a.expected_run)
    print(json.dumps(attest(active,token,a.mode,a.application)))


def model_class(actor):
    import hashlib
    import inspect
    import ray
    from ray.llm._internal.serve.core.server.llm_server import LLMServer as original
    server=actor._replica_impl._user_callable_wrapper._callable
    actual=type(server)
    config=server.engine._engine_client.vllm_config
    engine=dict(enforce_eager=config.model_config.enforce_eager,graph_mode=config.compilation_config.cudagraph_mode.name,
                compilation_mode=config.compilation_config.mode.name,capture_sizes=config.compilation_config.cudagraph_capture_sizes)
    return dict(actor=ray.get_runtime_context().get_actor_id(),module=actual.__module__,name=actual.__name__,
                engine=engine,stock=actual is original,base_is_stock=actual.__base__ is original,
                method_overrides=sorted(k for k,v in actual.__dict__.items() if hasattr(original,k) and callable(v) and k!="__init__") if actual is not original else [],
                declared_methods=sorted(k for k,v in actual.__dict__.items() if callable(v)) if actual is not original else [],
                source=hashlib.sha256(inspect.getsource(actual).encode()).hexdigest())


def attest_server(active,token,application,stock):
    import ray
    from ray.util.state import get_actor
    if __name__!="__main__":ray.cloudpickle.register_pickle_by_value(sys.modules[__name__])
    if not ray.is_initialized():ray.init(address=active["gcs"],ignore_reinit_error=True,logging_level="ERROR")
    app=get(active["dashboard"]+"/api/serve/applications/",token)["applications"][application]
    deployment,=[v for k,v in app["deployments"].items() if k.startswith("LLMServer:")]
    observed=[]
    for r in deployment["replicas"]:
        check(r["state"]=="RUNNING","unstable model class")
        row=get_actor(r["actor_id"])
        check(row and row.state=="ALIVE" and row.node_id==r["node_id"] and row.ray_namespace=="serve","incorrect deployment actor owner")
        actor=ray.get_actor(row.name,namespace=row.ray_namespace)
        check(actor._actor_id.hex()==r["actor_id"],"model actor changed")
        result=ray.get(actor.__ray_call__.remote(model_class),timeout=10)
        check(result["actor"]==r["actor_id"] and result["stock"]==stock and
              (stock or result["base_is_stock"] and not result["method_overrides"]),"model uses a different implementation")
        from bridge import CANDIDATE
        if CANDIDATE.exists() and read(CANDIDATE).get("engine_profile"):
            engine=result["engine"]
            check(engine["enforce_eager"] is False and engine["graph_mode"]=="FULL_DECODE_ONLY" and
                  engine["capture_sizes"],"live engine did not select the frozen decode graph mode")
        observed.append(result)
    check(observed,"missing model actor")
    return observed
