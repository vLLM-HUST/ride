"""Standalone experiment. Set RIDE_U3_ROOT and RIDE_U3_WEIGHTS to absolute paths."""
from functools import cache
from pathlib import Path

from .native import generate, load_service

MODEL_DIR = str(Path(__file__).resolve().parent / "model")
__all__ = ["MODEL_DIR", "generate", "load_service", "register"]


@cache
def register():
    """Register once when vLLM and Omni both discover this plugin."""
    from vllm_omni.diffusion.registry import register_diffusion_model

    register_diffusion_model("RideU3Pipeline", "ride_u3_omni.pipeline", "RideU3Pipeline")
