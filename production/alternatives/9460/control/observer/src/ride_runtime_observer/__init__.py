from ride.sdk import PythonControllerAdapter


class Adapter(PythonControllerAdapter):
    role = "runtime-observer"
    module = "ride_runtime_observer"
