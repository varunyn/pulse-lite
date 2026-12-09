"""The host's auxiliary model: one call path and one response-text reader."""
from __future__ import annotations

from typing import Any


def call(prompt: str) -> Any:
    """One auxiliary-model call with a single user message (raw response)."""
    from agent.auxiliary_client import call_llm  # type: ignore
    return call_llm(task="compression", messages=[{"role": "user", "content": prompt}])


def _field(obj: Any, name: str) -> Any:
    return obj.get(name) if isinstance(obj, dict) else getattr(obj, name, None)


def text_of(response: Any) -> str:
    """The text of a chat-completion style response, '' when it has none.

    Accepts a plain string, an OpenAI-style dict or object (`choices[0]
    .message.content`, string or content-part list, or legacy `.text`), or an
    object exposing `content` / `text` / `output_text` directly.
    """
    if response is None:
        return ""
    if isinstance(response, str):
        return response
    choices = _field(response, "choices")
    if not choices:
        for attribute in ("content", "text", "output_text"):
            value = getattr(response, attribute, None)
            if isinstance(value, str) and value.strip():
                return value
        return ""
    first = choices[0]
    message = _field(first, "message")
    if message is None:
        value = _field(first, "text")
        return value if isinstance(value, str) else ""
    content = _field(message, "content")
    if isinstance(content, list):
        content = " ".join(str(_field(part, "text") or "") for part in content)
    return content if isinstance(content, str) else ""


def complete(prompt: str) -> str:
    return text_of(call(prompt))
