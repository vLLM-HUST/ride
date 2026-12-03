"""Ray Serve application builder for installed RIDE application providers."""
from importlib.metadata import entry_points


def build_application(args: dict):
    """Resolve one installed v1 provider and pass its options to its builder."""
    if set(args) - {"provider", "options"}:
        raise ValueError("Expected only provider and options")
    name = args.get("provider")
    options = args.get("options", {})
    if not isinstance(name, str) or not name or not isinstance(options, dict):
        raise ValueError("Supply a provider name and an options object")

    providers = list(entry_points(group="ride.serve_applications.v1", name=name))
    if len(providers) != 1:
        raise ValueError(f"Expected one installed Serve provider {name!r}, found {len(providers)}")
    from ray.serve.deployment import Application

    application = providers[0].load()(options)
    if not isinstance(application, Application):
        raise TypeError(f"Serve provider {name!r} must return a bound Ray Serve Application")
    return application
