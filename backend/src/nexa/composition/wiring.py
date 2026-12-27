from __future__ import annotations

from .container import (
    AppContainer,
    PlaceholderReadPort,
    PlaceholderWritePort,
    ReplayBlockedWritePort,
)
from .settings import NexaSettings, RuntimeRole


def build_container(role: RuntimeRole, settings: NexaSettings | None = None) -> AppContainer:
    settings = settings or NexaSettings.from_env()
    return AppContainer(
        role,
        settings,
        PlaceholderReadPort(),
        ReplayBlockedWritePort() if role == "offline_replay" else PlaceholderWritePort(),
    )


def wire_api(settings=None):
    return build_container("api", settings)


def wire_worker(settings=None):
    return build_container("worker", settings)


def wire_cli(settings=None):
    return build_container("cli", settings)


def wire_offline_replay(settings=None):
    return build_container("offline_replay", settings)
