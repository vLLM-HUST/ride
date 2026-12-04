import secrets
import threading
from http.server import ThreadingHTTPServer

import pytest

from ride.runtime import Runtime
from ride.sdk import ApiError, RideClient
from ride.server import handler, management_credential
from test_sdk_lifecycle import Ray, SPEC


def test_production_writer_requires_auth_and_job_identity(tmp_path):
    key = secrets.token_urlsafe(32)
    path = tmp_path / "operator"
    path.write_text(key)
    path.chmod(0o600)
    config = dict(production_writes=True, management_token_file=str(path),
                  workspace="owned", state_file=str(tmp_path / "state.json"))
    jobs = Ray()
    runtime = Runtime(config, jobs)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler({}, runtime)) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = f"http://127.0.0.1:{server.server_port}"
        try:
            plain, writer = RideClient(url), RideClient(url,token=key)
            with pytest.raises(ApiError) as error:
                plain.models.start("model", SPEC, operation_id="one", expected_job_id=None)
            assert error.value.status == 403
            for path, body in [("start", SPEC), ("stop", {}), ("stop", {"expected_job_id": None})]:
                with pytest.raises(ApiError) as error:
                    writer.post("/api/v1/model-services/model/" + path, body)
                assert error.value.status == 409
            assert not jobs.submitted and not jobs.stopped
            first = writer.models.start("model",SPEC,operation_id="one",expected_job_id=None)
            assert writer.models.start("model",SPEC,operation_id="one",expected_job_id=None)==first
            with pytest.raises(ApiError):
                writer.models.stop("model",expected_job_id="other")
            assert not jobs.stopped
            writer.models.stop("model",expected_job_id=first["job_id"])
            assert jobs.stopped == [first["job_id"]]
        finally:
            server.shutdown()
            thread.join()
            runtime.close()


def test_operator_file_permissions(tmp_path):
    path=tmp_path/"token"
    path.write_text("x"*32)
    path.chmod(0o644)
    with pytest.raises(ValueError):
        management_credential(dict(production_writes=True,management_token_file=str(path)))
