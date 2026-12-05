"""Exercise the production lifespan's replacement HTTPX client over loopback."""
import asyncio
import json

from fastapi import FastAPI, Request
from test_model_request_id_tcp import listen
from thunderagent_controller_mod.ride_managed.upstream import create_original_application
from thunderagent_controller_mod.serving.request_id import ModelRequestID


async def main():
    model = FastAPI()
    observed = []

    @model.post("/v1/chat/completions")
    async def generated(request: Request):
        observed.append(request.headers.getlist("x-request-id"))
        return {"received": True}

    async with listen(model) as backend:
        app = create_original_application([backend], scheduler_interval=10, metrics_interval=10)
        router = app.state.upstream_router
        initial = router.client
        async with app.router.lifespan_context(app):
            assert initial is not router.client and initial.is_closed
            async def inner(scope, receive, send):
                response = await router.client.post(backend + "/v1/chat/completions", json={})
                assert response.json()["received"]
            middleware = ModelRequestID(inner)
            for headers in [[(b"x-request-id", b"started-client.7")], []]:
                await middleware(dict(type="http", method="POST", path="/v1/chat/completions",
                                      headers=headers), None, None)
            assert observed == [["started-client.7"], []]
        print(json.dumps(dict(initial_closed=initial.is_closed,
                              replacement_closed=router.client.is_closed, model_headers=observed)))


if __name__ == "__main__":
    asyncio.run(main())
