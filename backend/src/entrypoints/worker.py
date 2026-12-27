from nexa.composition import AppContainer, NexaSettings
from nexa.composition.wiring import wire_worker


def create_worker_container() -> AppContainer:
    return wire_worker(NexaSettings.from_env())
