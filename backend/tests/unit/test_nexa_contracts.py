import importlib
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime

import pytest

from nexa.contracts.run import EventCursor
from nexa.contracts.security import SecurityContext


def test_package_tree_imports():
    modules = [
        "entrypoints.api",
        "entrypoints.worker",
        "entrypoints.cli",
        "nexa.composition.settings",
        "nexa.composition.container",
        "nexa.composition.wiring",
        "nexa.contracts.security",
        "nexa.contracts.run",
        "nexa.contracts.tool",
        "nexa.contracts.model",
        "nexa.contracts.errors",
        "nexa.contracts.ports.control",
        "nexa.contracts.ports.runstore",
        "nexa.contracts.ports.knowledge",
        "nexa.contracts.ports.connector_read",
        "nexa.contracts.ports.connector_write",
        "nexa.contracts.ports.model_provider",
        "nexa.contracts.ports.queue",
        "nexa.contracts.ports.storage",
        "nexa.contracts.ports.model_gateway",
        "nexa.contracts.ports.extensions",
        "nexa.l1_interface",
        "nexa.l2_application",
        "nexa.l3_scenarios",
        "nexa.l4_capabilities",
        "nexa.l4_capabilities.knowledge",
        "nexa.l4_capabilities.biz.queries",
        "nexa.l4_capabilities.biz.commands",
        "nexa.l5_model_gateway",
        "nexa.l6_adapters",
        "nexa.x1_governance",
        "nexa.x2_observability",
    ]
    for module in modules:
        assert importlib.import_module(module)


def test_dto_is_frozen_and_cursor_roundtrip():
    now = datetime.now(UTC)
    ctx = SecurityContext("t", "p", "a", frozenset(), frozenset(), frozenset(), "r", now, now)
    with pytest.raises(FrozenInstanceError):
        ctx.tenant_id = "other"
    assert EventCursor.parse("run:3").format() == "run:3"
    with pytest.raises(ValueError):
        EventCursor.parse("bad")
