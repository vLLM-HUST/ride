from copy import deepcopy

import pytest

from native_conflict import build


def test_native_uses_only_the_bound_qwen_and_preserves_neighbor(tmp_path):
    model="Qwen2.5-0.5B-Instruct"
    small={"model_loading_config":{"model_id":"qwen-0.5b","model_source":str(tmp_path/model)},
           "deployment_config":{"num_replicas":1,"autoscaling_config":None,"ray_actor_options":{"resources":{"NPU":1}}},
           "server_cls":"guarded","runtime_env":{"env_vars":{"RIDE_KV_RESET_TOKEN_FILE":"secret-path","PYTHONPATH":"installed"}}}
    large={"model_loading_config":{"model_id":"qwen-7b"}}
    source={"id":"ride-v01-neighbor","endpoint":"http://127.0.0.1:18671/ride-v01-neighbor",
            "external_scaler_enabled":True,"args":{"llm_configs":[small,large]}}
    saved=deepcopy(source)
    result=build(source,"prod-abc",[tmp_path])
    assert source==saved and result["external_scaler_enabled"] is False
    chosen,=result["args"]["llm_configs"]
    assert chosen["model_loading_config"]==small["model_loading_config"] and "server_cls" not in chosen
    assert chosen["runtime_env"]["env_vars"]=={"PYTHONPATH":"installed"}
    assert chosen["deployment_config"]["autoscaling_config"]["max_replicas"]==2
    assert "num_replicas" not in chosen["deployment_config"]
    with pytest.raises(ValueError):
        build(source,"prod-abc",[tmp_path/"foreign"] )
