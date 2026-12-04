"""Regression tests for provenance, resource release and strict hardware profile isolation."""
import hashlib
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase, mock

from measure import write
from mixed_target import (assert_profile,capacity_readback,check_capacity_effect,live_ray,
                          model_sources,npu_model)


class Targets(TestCase):
    def setUp(self):
        self.hosts={"node"+str(i):"host"+str(i%2) for i in range(4)}
        self.ips={n:"10.0.0."+str(i) for i,n in enumerate(self.hosts)}
        self.nodes=[dict(NodeID=n,NodeManagerAddress=self.ips[n],Alive=True,Resources={"NPU":1,"ride9460":1}) for n in self.hosts]
        self.ray=SimpleNamespace(__version__="2.60.0",get_runtime_context=lambda:SimpleNamespace(gcs_address="owned"),
                      nodes=lambda:self.nodes,cluster_resources=lambda:{"NPU":4},available_resources=lambda:{"NPU":2})
        self.bound=dict(hardware_profile="9460-ascend",node_ips=self.ips,node_hosts=self.hosts,gcs="owned")

    @mock.patch.dict(os.environ,{"RIDE_HARDWARE_PROFILE":"9460-ascend"})
    def test_live_generation_requires_owner_nodes_and_second_physical_host(self):
        live_ray(self.ray,"owned",self.bound)
        with self.assertRaisesRegex(ValueError,"cross-host"):
            live_ray(self.ray,"owned",dict(self.bound,node_hosts={n:"same" for n in self.hosts}))
        self.nodes[0]["Resources"].pop("ride9460")
        with self.assertRaisesRegex(ValueError,"owner resource"):live_ray(self.ray,"owned",self.bound)

    @mock.patch.dict(os.environ,{"RIDE_HARDWARE_PROFILE":"9455-a6000"})
    def test_gpu_gate_does_not_accept_npu_evidence(self):
        with self.assertRaisesRegex(ValueError,"differs"):assert_profile(self.bound)
        with self.assertRaisesRegex(ValueError,"A6000"):live_ray(self.ray,"owned")
        self.ray.cluster_resources=lambda:{"GPU":4}
        live_ray(self.ray,"owned")

    @mock.patch.dict(os.environ,{"RIDE_HARDWARE_PROFILE":"9460-ascend"})
    def test_unattributed_allocation_and_resource_release(self):
        def group(i):
            return dict(ready=1,target=1,replicas=[dict(actor_id=str(i),node_id="node"+str(i),state="RUNNING")])
        before=capacity_readback(self.ray,self.bound,group(0),group(1))
        after=dict(before,available=1,actors=dict(before["actors"],new="node2"))
        check_capacity_effect("capacity.up",dict(npu_before=before,npu_after=after),self.bound)
        check_capacity_effect("capacity.down",dict(npu_before=after,npu_after=before),self.bound)
        with self.assertRaisesRegex(ValueError,"allocation or release"):
            check_capacity_effect("capacity.down",dict(npu_before=before,npu_after=before),self.bound)
        self.ray.available_resources=lambda:{"NPU":1}
        with self.assertRaisesRegex(ValueError,"unattributed"):capacity_readback(self.ray,self.bound,group(0),group(1))

    def test_model_readback_validates_tokenizer_and_guarded_capability(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp); key=root/"kv-writer.token";key.touch(mode=0o600)
            rows=[];lock={}
            for name in ("qwen-0.5b","qwen-7b"):
                d=root/name;d.mkdir()
                files={}
                for file in ("config.json","tokenizer.json","tokenizer_config.json","vocab.json","merges.txt"):
                    (d/file).write_text(file)
                    files[file]=hashlib.sha256(file.encode()).hexdigest()
                lock[name]=files
                row=dict(model_loading_config={"model_id":name,"model_source":str(d)},
                         deployment_config={"num_replicas":1,"ray_actor_options":{"resources":{"NPU":1}}})
                if name=="qwen-0.5b":
                    row.update(server_cls="ride_serve_kv.guarded_server.LLMServer",log_engine_metrics=False,engine_kwargs={"disable_log_stats":False},
                               runtime_env={"env_vars":{"RIDE_KV_RESET_TOKEN_FILE":str(key)}})
                rows.append(row)
            cfg={"external_scaler_enabled":True,"args":{"llm_configs":rows}}
            write(root/"mixed-model-lock.json",lock)
            src,_=npu_model(cfg,root)
            self.assertEqual(src["qwen-7b"],str(root/"qwen-7b"))
            with self.assertRaisesRegex(ValueError,"distinct mixed"):
                model_sources({"args":{"llm_configs":rows[:1]}})
            rows[0]["log_engine_metrics"]=True
            with self.assertRaisesRegex(ValueError,"guarded engine"):npu_model(cfg,root)
            rows[0]["log_engine_metrics"]=False
            (root/"qwen-7b"/"tokenizer.json").write_text("changed")
            with self.assertRaisesRegex(ValueError,"digest"):npu_model(cfg,root)
            with self.assertRaisesRegex(ValueError,"scaling"):npu_model(dict(cfg,external_scaler_enabled=False),root)
