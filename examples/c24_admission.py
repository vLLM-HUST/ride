"""Private C24 load test only. A single gate owns all streams on this replica.

Decide once for the entire run, before admitting any traffic. Unknown or
mixed workloads keep FIFO. Drain before switching. Do not copy the fixed
length generation options here into user requests.
"""
from ride.sdk.streaming import StreamAdmission


def _fixed_length(request):
    return (
        isinstance(request, dict)
        and request.get("model") == "qwen3.5-9b"
        and request.get("stream") is True
        and request.get("ignore_eos") is True
        and type(request.get("max_tokens")) is int
        and request["max_tokens"] == 256
        and "max_completion_tokens" not in request
        and request.get("temperature") == 0
        and request.get("chat_template_kwargs") == {"enable_thinking": False}
    )


class _LoadTest:
    def __init__(self, enabled):
        self._ramp = enabled
        self._policy = StreamAdmission(limit=24, initial=6 if enabled else 24,
                                       maximum=11 if enabled else 24, step=1)

    @property
    def policy(self):
        return "short-output-trial" if self._ramp else "fifo"

    @property
    def gate(self):
        return self._policy.gate

    @property
    def peaks(self):
        return self._policy.peak_streams, self._policy.peak_prefill

    def stream(self, ident, request):
        if self._ramp and not _fixed_length(request):
            raise ValueError("Stop the experiment and drain before changing the load")
        return self._policy.stream(ident)


def c24(*, ramp=False, isolated=False, templates=()):
    """Pass a finite list of all planned templates on a dedicated test replica."""
    if type(ramp) is not bool or type(isolated) is not bool:
        raise ValueError("Explicit boolean options required")
    eligible = (ramp and isolated and isinstance(templates, (tuple, list))
                and len(templates) > 0 and all(map(_fixed_length, templates)))
    return _LoadTest(eligible)
