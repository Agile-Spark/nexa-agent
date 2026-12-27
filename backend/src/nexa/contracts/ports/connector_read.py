from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol

from ..security import SecurityContext


class BizReadPort(Protocol):
    async def query(
        self, ctx: SecurityContext, resource: str, params: Mapping[str, Any]
    ) -> Mapping[str, Any]: ...
