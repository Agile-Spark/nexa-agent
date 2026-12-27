from nexa.composition import AppContainer, NexaSettings
from nexa.composition.wiring import wire_cli


def create_cli_container() -> AppContainer:
    return wire_cli(NexaSettings.from_env())
