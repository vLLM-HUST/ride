"""DDUMM's single-device service and the same fixed recipe as RIDE's U3 worker."""
import hashlib
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import weakref


def load_service():
    """Return a resident InferenceService028. The caller owns service.close()."""
    root = Path(os.environ["RIDE_U3_ROOT"])
    weights = Path(os.environ["RIDE_U3_WEIGHTS"])
    if not root.is_absolute() or not weights.is_absolute():
        raise ValueError("RIDE_U3_ROOT and RIDE_U3_WEIGHTS must be absolute paths")
    if not (root / "dumm/demo_028/service.py").is_file():
        raise ValueError("RIDE_U3_ROOT must point to a DDUMM checkout")
    checkpoint = weights / "checkpoint_step002100.pt"
    with checkpoint.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if digest != "6073f50360bc6b1669c3f9c488a3a78fbffb1de17c4ed551742cc5e04942fba5":
        raise RuntimeError("Unexpected DDUMM step 2100 checkpoint")
    os.environ.update(HF_HUB_OFFLINE="1", TRANSFORMERS_OFFLINE="1",
                      BARD_VL_CODE_ROOT=str(root / "third_party/Bard-VL"),
                      INSIGHTTOK_ROOT=str(root / "third_party/InsightTok"))
    sys.path.insert(0, str(root))
    import torch
    import torch_npu  # noqa: F401
    from dumm.demo_028.service import InferenceService028

    if torch.npu.device_count() != 1 or "910B2" not in torch.npu.get_device_name(0):
        raise RuntimeError("Expected one visible 910B2")
    scratch = TemporaryDirectory(prefix="ride-omni-u3-")
    try:
        service = InferenceService028(
            model_path=weights / "Bard-VL-B4-Mask-8B-Instruct", checkpoint=checkpoint,
            insighttok_ckpt=weights / "InsightTok/insight_tok.pt", device="npu:0",
            dtype="bf16", attention_backend="explicit", detail_attention_backend="explicit",
            output_root=Path(scratch.name))
        weakref.finalize(service, scratch.cleanup)
        torch.npu.synchronize()
        return service
    except BaseException:
        scratch.cleanup()
        raise


def make_request(service, prompt, size, seed, steps):
    from dumm.demo_028.schemas import InferenceRequest028, InferenceParams028

    if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > 4096 or "\x00" in prompt:
        raise ValueError("Expected one nonempty text prompt of at most 4096 characters")
    if type(size) is not int or size not in (512, 1024):
        raise ValueError("Expected 512 or 1024 square")
    if type(steps) is not int or steps < 1 or type(seed) is not int:
        raise ValueError("Expected a positive step count and integer seed")
    params = InferenceParams028(seed=seed, steps=steps, height=size, width=size, temperature=0.0,
                                choice_noise="none", choice_temperature=0.0,
                                source_min_pixels=size * size, source_max_pixels=size * size)
    return InferenceRequest028("t2i", [service.make_user_message(prompt)], params)


def generate(service, prompt, size, seed=42, steps=8):
    """Generate one PIL image, with no batch, event flattening or history."""
    import torch

    request = make_request(service, prompt, size, seed, steps)
    torch.npu.synchronize()
    result = service.generate(request)
    torch.npu.synchronize()
    return extract_image(service, result, size)


def extract_image(service, result, size):
    from PIL import Image

    part, = result.assistant_message["content"]
    if part["type"] != "image":
        raise RuntimeError("Expected a single DDUMM image")
    path = Path(part["source_path"]).resolve()
    if path.parent != service.assets.root:
        raise RuntimeError("Unexpected DDUMM output path")
    try:
        with Image.open(path) as png:
            if png.format != "PNG" or png.size != (size, size):
                raise RuntimeError("Invalid DDUMM PNG")
            png.verify()
        image = part["image"]
        if not isinstance(image, Image.Image) or image.size != (size, size):
            raise RuntimeError("Invalid DDUMM image")
        return image
    finally:
        path.unlink(missing_ok=True)
