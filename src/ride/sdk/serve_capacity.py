"""Capacity writer for one operator-bound Serve application and deployment."""
from urllib.parse import quote

from .client import PeerClient


class ServeCapacity:
    @staticmethod
    def discover(dashboard, route_prefix, *, deployment=None, token=None):
        """Resolve a route against the Dashboard; a multi-model app needs an exact deployment ID."""
        if not isinstance(route_prefix, str) or not route_prefix.startswith("/"):
            raise ValueError("A Serve route prefix is required")
        peer = PeerClient(dashboard, token=token, timeout=10)
        apps = peer.get("/api/serve/applications/")["applications"]
        names = [name for name, app in apps.items() if app.get("route_prefix") == route_prefix]
        if len(names) != 1:
            raise ValueError("Expected exactly one Serve application for the requested route")
        name = names[0]
        choices = [key for key in apps[name]["deployments"] if key.startswith("LLMServer:")]
        if deployment is not None:
            choices = [key for key in choices if key == deployment]
        if len(choices) != 1:
            raise ValueError("Provide an unambiguous live LLMServer deployment ID")
        return name, choices[0]

    def __init__(self, dashboard, application, deployment, *, token=None):
        self.peer = PeerClient(dashboard, token=token, timeout=10)
        self.app = application
        self.deployment = deployment
        self.epoch = self.observe()["deployed_at"]

    def observe(self):
        app = self.peer.get("/api/serve/applications/")["applications"][self.app]
        config = app.get("deployed_app_config") or {}
        if (not app["external_scaler_enabled"] or config.get("autoscaling_policy")
                or any(d["deployment_config"].get("autoscaling_config")
                       for d in app["deployments"].values())):
            raise ValueError("Conflicting capacity writer")
        dep = app["deployments"][self.deployment]
        replicas = [{k:r.get(k) for k in ("replica_id","state","node_id","node_ip","actor_id","pid")}
                    for r in dep["replicas"]]
        return dict(application=self.app, deployment=self.deployment,
                    deployed_at=app["last_deployed_time_s"], target=dep["target_num_replicas"],
                    replicas=replicas, ready=sum(r["state"]=="RUNNING" for r in replicas))

    def submit(self, expected, target, *, request_level_drain=False):
        state = self.observe()
        if state["deployed_at"] != self.epoch or state["target"] != expected:
            raise ValueError("Serve application epoch or target changed")
        if type(target) is not int or target < 1:
            raise ValueError("Expected a positive integral capacity")
        if target < expected and not request_level_drain:
            raise ValueError("Program-level drain evidence required for shrink")
        route = "/api/v1/applications/{}/deployments/{}/scale".format(
            quote(self.app,safe=""),quote(self.deployment,safe=""))
        reply = self.peer.post(route, {"target_num_replicas":target})
        return dict(status="ACCEPTED",before=state,target=target,reply=reply)
