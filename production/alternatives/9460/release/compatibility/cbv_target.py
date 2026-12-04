"""An importable FastAPI endpoint, deserialized by a real Serve replica."""
import os
from fastapi import FastAPI
from ray import serve

app=FastAPI()

@serve.deployment(num_replicas=1,ray_actor_options={"num_cpus":1})
@serve.ingress(app)
class Ingress:
    @app.get("/v1/models")
    def models(self):
        return dict(model="cpu-ingress-test",pid=os.getpid(),replica=serve.get_replica_context().replica_id.unique_id)
