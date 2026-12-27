import asyncio
import logging

from nexa.composition import AppContainer, NexaSettings
from nexa.composition.wiring import run_worker, wire_worker


def create_worker_container() -> AppContainer:
    return wire_worker(NexaSettings.from_env())


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run_worker(NexaSettings.from_env()))
