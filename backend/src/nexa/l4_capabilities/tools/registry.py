from collections.abc import Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass, replace
from typing import Any

from jsonschema.validators import validator_for
from pydantic import BaseModel

from nexa.contracts.errors import ToolNotFoundError
from nexa.contracts.tool import ToolHandler, ToolSpec
from nexa.l4_capabilities.biz.commands import BizWriteCommand

TargetValidator = Callable[[Mapping[str, Any], str], None]


@dataclass(frozen=True, slots=True)
class RegisteredTool:
    spec: ToolSpec
    handler: ToolHandler
    args_model: type[BaseModel] | None
    write_command: BizWriteCommand | None = None
    target_validator: TargetValidator | None = None


class ToolRegistry:
    def __init__(self) -> None:
        self._tools: dict[str, RegisteredTool] = {}

    def register(
        self, spec: ToolSpec, handler: ToolHandler, *, args_model: type[BaseModel] | None = None
    ) -> None:
        if not spec.name.strip() or not spec.version.strip() or spec.name in self._tools:
            raise ValueError("Tool requires a unique nonempty name and a nonempty version.")
        schema = deepcopy(dict(spec.input_schema))
        validator_for(schema).check_schema(schema)
        stored = replace(
            spec, input_schema=schema, output_schema=deepcopy(dict(spec.output_schema))
        )
        self._tools[spec.name] = RegisteredTool(stored, handler, args_model)

    def register_write(
        self,
        spec: ToolSpec,
        write_command: BizWriteCommand,
        *,
        args_model: type[BaseModel] | None = None,
        target_validator: TargetValidator | None = None,
    ) -> None:
        if spec.effect != "write":
            raise ValueError("Write tools must declare effect='write'.")
        if not spec.name.strip() or not spec.version.strip() or spec.name in self._tools:
            raise ValueError("Tool requires a unique nonempty name and a nonempty version.")
        schema = deepcopy(dict(spec.input_schema))
        validator_for(schema).check_schema(schema)
        stored = replace(
            spec, input_schema=schema, output_schema=deepcopy(dict(spec.output_schema))
        )

        async def _unused_handler(ctx, args):
            raise RuntimeError("Write tools execute through the registered write command.")

        self._tools[spec.name] = RegisteredTool(
            stored, _unused_handler, args_model, write_command, target_validator
        )

    def get(self, name: str) -> RegisteredTool:
        try:
            tool = self._tools[name]
        except KeyError:
            raise ToolNotFoundError("Tool is not registered.") from None
        return replace(tool, spec=deepcopy(tool.spec))

    def list_specs(self, effect: str | None = None) -> tuple[ToolSpec, ...]:
        return tuple(
            deepcopy(tool.spec)
            for tool in self._tools.values()
            if effect is None or tool.spec.effect == effect
        )

    def to_openai_tools(self) -> list[dict[str, Any]]:
        return [
            {
                "type": "function",
                "function": {
                    "name": spec.name,
                    "description": spec.description,
                    "parameters": spec.input_schema,
                },
            }
            for spec in self.list_specs()
        ]
