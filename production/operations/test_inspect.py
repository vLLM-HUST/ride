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
