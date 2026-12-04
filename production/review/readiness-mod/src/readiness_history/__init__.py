"""Track a model Job's observed readiness using the public RIDE SDK."""
from ride.sdk import PythonControllerAdapter


class Adapter(PythonControllerAdapter):
    role = "model-readiness-history"
    module = "readiness_history"
