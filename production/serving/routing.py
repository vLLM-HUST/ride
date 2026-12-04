"""Child-process environment for the isolated Ray 2.60 cluster launcher."""
import argparse
import os

VARIABLE = "RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING"


def cluster_environment(base, mode):
    if mode not in ("ray-default","single-ingress"):
        raise ValueError("Unknown Ray 2.60 proxy mode")
    env=dict(base)
    env[VARIABLE]="0" if mode=="single-ingress" else "1"
    return env


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description="Run a new, job-owned Ray node process under the selected proxy profile")
    parser.add_argument("mode",choices=["ray-default","single-ingress"])
    parser.add_argument("command",nargs=argparse.REMAINDER)
    args=parser.parse_args()
    if not args.command:parser.error("Specify the new cluster-member launcher to execute")
    os.execvpe(args.command[0],args.command,cluster_environment(os.environ,args.mode))
