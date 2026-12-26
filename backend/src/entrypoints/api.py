from nexa.composition import AppContainer, NexaSettings
from nexa.composition.wiring import wire_api


def create_api_container() -> AppContainer:
    return wire_api(NexaSettings.from_env())
