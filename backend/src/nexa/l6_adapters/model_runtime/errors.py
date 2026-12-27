from asyncio import CancelledError

import openai
from litellm.exceptions import MidStreamFallbackError

from ...contracts.errors import (
    ModelGatewayError,
    ModelRequestError,
    ModelResponseError,
    ModelTimeoutError,
    ModelUnavailableError,
)


def translate_provider_error(error: BaseException) -> BaseException:
    if isinstance(error, (ModelGatewayError, CancelledError, GeneratorExit)):
        return error
    # LiteLLM can remap a stream decoder's validation error before wrapping it.
    if isinstance(error.__context__, openai.APIResponseValidationError):
        return ModelResponseError("Model provider returned an invalid response")
    if isinstance(error, MidStreamFallbackError) and error.original_exception is not None:
        original = error.original_exception
        cause = original.__context__
        # LiteLLM hashes choice indices while decoding a chunk and maps the
        # resulting TypeError to a connection error before yielding the chunk.
        if (
            isinstance(original, openai.APIConnectionError)
            and isinstance(cause, TypeError)
            and str(cause).startswith("unhashable type:")
        ):
            return ModelResponseError("Invalid provider stream payload")
        translated = translate_provider_error(original)
        if isinstance(translated, ModelGatewayError):
            return translated
    status = getattr(error, "status_code", None)
    if isinstance(error, (TimeoutError, openai.APITimeoutError)) or status in (408, 504):
        return ModelTimeoutError("Model provider timed out")
    if isinstance(error, openai.APIResponseValidationError):
        return ModelResponseError("Model provider returned an invalid response")
    if (
        isinstance(error, (openai.APIConnectionError, openai.RateLimitError))
        or status == 429
        or (isinstance(status, int) and status >= 500)
    ):
        return ModelUnavailableError("Model provider unavailable")
    if type(error) is openai.APIError:
        return ModelUnavailableError("Model provider unavailable")
    if isinstance(error, (openai.OpenAIError, ValueError, TypeError)) or type(
        error
    ).__module__.split(".")[0] in {"litellm", "openai"}:
        return ModelRequestError("Model provider rejected the request")
    return error
