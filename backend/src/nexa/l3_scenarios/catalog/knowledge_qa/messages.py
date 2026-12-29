from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class PromptMessage:
    role: str
    content: str
