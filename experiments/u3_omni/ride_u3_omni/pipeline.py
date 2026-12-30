"""Single-stage eager diffusion entry point. DDUMM owns all three weight sources."""
import weakref

import torch
from vllm.utils.torch_utils import set_default_torch_dtype
from vllm_omni.diffusion.data import DiffusionOutput

from .native import generate, load_service, make_request


class RideU3Pipeline(torch.nn.Module):
    # A full DDUMM request is the unit of execution. Benchmark warmup uses
    # the actual request instead of Omni's synthetic one-step diffusion run.
    dummy_run_num_frames = 0
    weights_sources = ()
    supports_step_execution = True

    def __init__(self, *, od_config):
        super().__init__()
        if (od_config.enable_cpu_offload or od_config.enable_layerwise_offload
                or od_config.cache_backend not in (None, "none") or od_config.quantization_config is not None):
            raise ValueError("DDUMM requires execution without offload, diffusion caches or quantization")
        self.service = None
        self._states = weakref.WeakValueDictionary()

    def load_weights(self, weights):
        # Omni calls this after leaving its default device context, but inside a
        # dtype override. Match the standalone DDUMM process's default float32.
        if next(iter(weights), None) is not None or self.service is not None:
            raise RuntimeError("DDUMM loads its native weights exactly once")
        with set_default_torch_dtype(torch.float32):
            self.service = load_service()
        self._close = weakref.finalize(self, self.service.close)
        from .steps import _install_qk
        _install_qk(self.service.dumm.model)
        return set()  # No nn.Parameters outside InferenceService028.

    def _args(self, prompts, params):
        if self.service is None:
            raise RuntimeError("DDUMM has not loaded")
        if len(prompts) != 1 or params.num_outputs_per_prompt != 1 or params.num_frames != 1:
            raise ValueError("Use one U3 prompt and one output image per request")
        prompt = prompts[0]
        if isinstance(prompt, dict):
            if prompt.get("multi_modal_data") or prompt.get("negative_prompt"):
                raise ValueError("Only text-to-image is supported")
            prompt = prompt["prompt"]
        width = 512 if params.width is None else params.width
        height = 512 if params.height is None else params.height
        if height != width:
            raise ValueError("Expected a square canvas")
        steps = 8 if params.num_inference_steps is None else params.num_inference_steps
        return prompt, width, params.seed, steps

    def forward(self, req):
        image = generate(self.service, *self._args(req.prompts, req.sampling_params))
        return DiffusionOutput(output=[image])

    def prepare_encode(self, state):
        from .steps import encode

        request = make_request(self.service, *self._args(state.prompts, state.sampling))
        encode(self.service, request, state)
        # InputBatch carries IDs, not state.extra. Runner owns state lifetime,
        # including cancellation and admission of new rows between steps.
        self._states[state.request_id] = state
        return state

    def denoise_step(self, batch):
        from .steps import predict

        states = [self._states[rid] for rid in batch.request_ids]
        return predict(self.service.dumm.model, states, batch.latents)

    def step_scheduler(self, state, noise_pred):
        from .steps import advance

        advance(state, noise_pred)

    def post_decode(self, state):
        from .steps import decode

        self._states.pop(state.request_id)
        return DiffusionOutput(output=[decode(self.service, state)])
