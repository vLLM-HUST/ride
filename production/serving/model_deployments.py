"""Resolve logical model IDs against the keys actually reported by the scoped Serve application."""
from urllib.parse import urlsplit


def resolve(deployments, models):
    names={}
    for model in models:
        if not isinstance(model,str) or not model:
            raise ValueError("Expected a nonempty served model ID")
        # Ray 2.60 core/server/builder.py normalizes names. Older deployments can retain the literal model ID.
        candidates={"LLMServer:"+model,"LLMServer:"+model.replace("/","--").replace(".","_")}
        actual=candidates.intersection(deployments)
        if len(actual)!=1:
            raise ValueError(f"Expected one live LLMServer for {model!r}, found {sorted(actual)}")
        names[model]=actual.pop()
    if not names or len(set(names.values()))!=len(names):
        raise ValueError("Logical model IDs collide on a live deployment")
    return names


def at_route(applications, application, endpoint, models):
    route=urlsplit(endpoint).path.rstrip("/") or "/"
    owners=[n for n,a in applications.items() if (a.get("route_prefix") or "").rstrip("/")==route.rstrip("/")
            and a.get("route_prefix") is not None]
    if owners!=[application]:
        raise ValueError("Serve route does not uniquely identify the bound application")
    return resolve(applications[application]["deployments"],models)


def discover(dashboard, token, application, endpoint, models):
    from ride.sdk import PeerClient
    status=PeerClient(dashboard,token=token,timeout=10).get("/api/serve/applications/")
    return at_route(status["applications"],application,endpoint,models)
