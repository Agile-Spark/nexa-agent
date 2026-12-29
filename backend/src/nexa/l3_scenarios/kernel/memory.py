from collections import deque
from collections.abc import Iterable, Mapping
from typing import Literal, TypedDict

from nexa.contracts.run import validate_persistable_string


class ChatMessage(TypedDict):
    role: Literal["user", "assistant"]
    content: str


class MemoryAssembler:
    def __init__(self, max_messages: int = 8) -> None:
        if max_messages < 0:
            raise ValueError("max_messages cannot be negative")
        self.max_messages = max_messages

    def assemble(self, history: Iterable[object]) -> tuple[ChatMessage, ...]:
        messages: deque[ChatMessage] = deque(maxlen=self.max_messages)
        for item in history:
            if not isinstance(item, Mapping):
                continue
            role, content = item.get("role"), item.get("content")
            if role not in ("user", "assistant") or not isinstance(content, str):
                continue
            content = content.strip()
            if not content:
                continue
            try:
                validate_persistable_string(content)
            except ValueError:
                continue
            messages.append({"role": role, "content": content})
        return tuple(messages)
