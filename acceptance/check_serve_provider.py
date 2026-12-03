"""Check installed distributions with the official Ray 2.60.0 app builder (no cluster)."""
from pathlib import Path

import ray
import yaml
from ray.serve._private.api import call_user_app_builder_with_args_if_necessary
from ray.serve.schema import ServeDeploySchema
from pkgutil import resolve_name


def main():
    assert ray.__version__ == "2.60.0", ray.__version__
    example = Path(__file__).resolve().parents[1] / "examples/ray-serve-llm-request-throttling.yaml"
    config = ServeDeploySchema.model_validate(yaml.safe_load(example.read_text()))
    controller = config.applications[-1]
    builder = resolve_name(controller.import_path)
    app = call_user_app_builder_with_args_if_necessary(builder, controller.args)
    assert app._bound_deployment.name == "ThunderAgent"
    for args in ({}, {"provider": "unknown-provider"}):
        try:
            builder(args)
        except ValueError:
            continue
        raise AssertionError(f"Unexpectedly accepted {args}")
    print(f"Ray {ray.__version__}: {len(config.applications)} application specs validated; "
          "ThunderAgent bound; empty and unknown providers rejected")


if __name__ == "__main__":
    main()
