"""Check the optional serving profile using the recorded 9460 driver/Kubernetes outputs."""
import json
from pathlib import Path
import re
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parents[3]/"production/serving"))
from ascend import BDF, crosses_hosts, validated_hardware
import pytest


def test_actual_pods_are_four_devices_and_one_host():
    root=HERE/"physical-1"
    pods=json.loads((root/"npu-pods.json").read_text())["items"]
    devices=[]
    for pod in pods:
        name=pod["metadata"]["name"]
        pci,={match.lower() for match in re.findall(BDF,(root/(name+".smi")).read_text())}
        assert "Ascend 910B2" in (root/(name+".mapping")).read_text()
        devices.append(dict(host=pod["spec"]["nodeName"],pci=pci,soc="Ascend910B2"))
    validated_hardware(devices)
    assert not crosses_hosts(4,[r["host"] for r in devices])
    assert crosses_hosts(1,[devices[0]["host"]])
    with pytest.raises(ValueError):
        validated_hardware([devices[0]]*4)
