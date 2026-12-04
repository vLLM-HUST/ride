from datetime import datetime,timezone
from inspect_runtime import snapshot

def test_alerts_and_projection():
    cfg=dict(application="app",workspace="test",management={"endpoint":"m"},dashboard={"endpoint":"d"},
             controllers=["mod"],model_services=["engine"],deployments=["llm"])
    data={"m":{"workspace":"test","run_id":"run","observed_at":datetime.fromtimestamp(100,timezone.utc).isoformat(),
               "controllers":[dict(id="mod",job_id="a",ready=False,job_status="FAILED",unexpected="private")],
               "model_services":[dict(id="engine",job_id="b",ready=True,job_status="RUNNING")],"operations":[]},
          "d":{"applications":{"app":{"status":"RUNNING","deployments":{"llm":{"target_num_replicas":2,"status":"HEALTHY","replicas":[{"state":"RUNNING"}]}}}}}}
    class Read:
        def __init__(self,url,**_):self.url=url
        def get(self,route):return data[self.url]
    first=snapshot(cfg,lambda:100,Read)
    assert {r['alert'] for r in first['alerts']}=={'job_unready','deployment_capacity_unhealthy'}
    assert 'private' not in str(first)
    data['m']['controllers'][0].update(ready=True,job_status="RUNNING")
    data['d']['applications']['app']['deployments']['llm']['target_num_replicas']=1
    assert not snapshot(cfg,lambda:100,Read)['alerts']
    assert snapshot(cfg,lambda:300,Read)['alerts'][0]['alert']=='stale_observation'


def test_programs_and_node_resources_show_only_the_target_application():
    node="node-a"
    table=dict(data=dict(result=dict(result=[
        dict(node_id=node,node_ip="10.0.0.1",state="ALIVE",resources_total={"NPU":1,"accelerator_type:Ascend910B2":1,"CPU":9}),
        dict(node_id="foreign",node_ip="10.0.0.2",state="ALIVE",resources_total={"GPU":2})])))
    cfg=dict(application="a",workspace="ws",management={"endpoint":"m"},dashboard={"endpoint":"d"},
             request={"endpoint":"q"},controllers=[],model_services=[],deployments=["LLMServer:m"],
             inspect_resources=True,inspect_program_ids=True)
    response={"/api/v1/status":{"workspace":"ws","observed_at":datetime.fromtimestamp(10,timezone.utc).isoformat()},
              "/api/serve/applications/":{"applications":{"a":{"status":"RUNNING","deployments":{"LLMServer:m":{
                  "target_num_replicas":1,"status":"HEALTHY","replicas":[dict(node_id=node,state="RUNNING")]}}}}},
              "/api/v0/nodes?detail=1":table,
              "/status":dict(active_programs=1,active_requests=1,waiting_requests=0,unknown_requests=0),
              "/programs":{"program-9":dict(status="RUNNING",state="thinking",step_count=2,
                                            profile={"internal":"private"},backend="private",context_len=10)}}
    class Reader:
        def __init__(self,*args,**kwargs):pass
        def get(self,r):return response[r]
    got=snapshot(cfg,lambda:10,Reader)
    assert got["program_objects"]==[dict(program_id="program-9",status="RUNNING",state="thinking",step_count=2)]
    assert got["resources"]==[dict(node_id=node,node_ip="10.0.0.1",capacity={"NPU":1,"accelerator_type:Ascend910B2":1})]
    assert not got["alerts"] and "private" not in str(got) and "foreign" not in str(got)
