from collections.abc import Iterable
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True, slots=True)
class ValidationOutcome:
    passed: bool
    issues: tuple[str, ...] = ()
    retryable: bool = False


class OutputValidator[Output](Protocol):
    def __call__(self, output: Output, /) -> ValidationOutcome: ...


class ValidationPipeline[Output]:
    def __init__(self, validators: Iterable[OutputValidator[Output]]) -> None:
        self.validators = tuple(validators)

    def validate(self, output: Output) -> ValidationOutcome:
        failures = [
            result for validator in self.validators if not (result := validator(output)).passed
        ]
        return ValidationOutcome(
            not failures,
            tuple(issue for result in failures for issue in result.issues),
            bool(failures) and all(result.retryable for result in failures),
        )
