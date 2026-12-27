"""同步兼容入口与存量身份异常映射。"""

import asyncio
from collections.abc import Coroutine
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from nexa.contracts.errors import (
    AccountConflictError,
    AuthenticationError,
    AuthorizationError,
    ControlStoreUnavailableError,
    LastAdminProtectedError,
    ResourceNotFoundError,
)
from rag_agent.identity.errors import (
    AuthStoreError,
    ConflictError,
    ForbiddenError,
    LastAdminError,
    NotFoundError,
    UnauthorizedError,
)


def run_identity[T](operation: Coroutine[Any, Any, T]) -> T:
    try:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(operation)
        # 存量同步入口也被现有异步调用方使用。
        with ThreadPoolExecutor(max_workers=1) as executor:
            return executor.submit(asyncio.run, operation).result()
    except LastAdminProtectedError as exc:
        raise LastAdminError(str(exc)) from exc
    except AccountConflictError as exc:
        raise ConflictError(str(exc)) from exc
    except AuthenticationError as exc:
        raise UnauthorizedError(str(exc)) from exc
    except ResourceNotFoundError as exc:
        raise NotFoundError(str(exc)) from exc
    except AuthorizationError as exc:
        raise ForbiddenError(str(exc)) from exc
    except ControlStoreUnavailableError as exc:
        raise AuthStoreError(str(exc)) from exc
