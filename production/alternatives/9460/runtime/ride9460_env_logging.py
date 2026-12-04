"""Keep torch_npu's getenv tracer from recording process environment values."""
import logging


class SuppressEnvironmentValues(logging.Filter):
    def filter(self,record):
        return False


logger=logging.getLogger("torch_npu.env")
if not any(isinstance(f,SuppressEnvironmentValues) for f in logger.filters):
    logger.addFilter(SuppressEnvironmentValues())
