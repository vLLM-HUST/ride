from ray import serve
@serve.deployment(ray_actor_options={"num_cpus":0})
class Probe:
    def __call__(self):
        return "policy-probe"
app=Probe.bind()

def deployment_policy(ctx):
    return 2,{}

def application_policy(contexts):
    return {deployment:2 for deployment in contexts},{}
