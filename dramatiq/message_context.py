# This file is a part of Dramatiq.
#
# Copyright (C) 2026 CLEARTYPE SRL <bogdan@cleartype.io>
#
# Dramatiq is free software; you can redistribute it and/or modify it
# under the terms of the GNU Lesser General Public License as published by
# the Free Software Foundation, either version 3 of the License, or (at
# your option) any later version.
#
# Dramatiq is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public
# License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

"""Explicit, encodable message context.

This module lets producers attach an explicit mapping of metadata to
the messages they send without having to thread that metadata through
each actor's business parameters.  The values are captured *at send
time*, encoded alongside the message and made available to the actor
processing it through :func:`get_message_context`::

    import dramatiq
    from dramatiq import get_message_context, message_context

    @dramatiq.actor
    def generate_report():
        context = get_message_context()
        run_label = context["run_label"]
        report_version = context["report_version"]
        ...

    with message_context(run_label="nightly", report_version=42):
        generate_report.send()

The context is stored in a :class:`~contextvars.ContextVar`, so it is
safe to use from worker threads that process many messages in turn and
from async actors that switch tasks on a shared event loop.  Nested
``message_context`` blocks override individual keys for their scope
and the previous scope is restored on exit.
"""

from __future__ import annotations

import contextvars
from contextlib import contextmanager
from typing import Any, Iterator, Mapping, Optional

from .errors import DramatiqError
from .middleware.middleware import MiddlewareError

#: The message option under which the context mapping is carried.  This
#: is reserved and should not be passed explicitly as an actor option.
MESSAGE_CONTEXT_OPTION = "dramatiq_message_context"


class MessageContextError(DramatiqError, MiddlewareError):
    """Raised when a message context contains values that cannot be
    encoded by the configured message encoder.

    Inheriting from :class:`~dramatiq.middleware.MiddlewareError`
    ensures that, when raised from middleware, the error propagates to
    the caller instead of being logged and swallowed, so an invalid
    message can never be published.
    """


#: The stack of active producer-side context scopes.  Each entry is an
#: already-snapshotted (copied and encoding-checked) mapping.
_PRODUCER_CONTEXT: contextvars.ContextVar[Optional[list[dict[str, Any]]]] = contextvars.ContextVar(
    "_PRODUCER_MESSAGE_CONTEXT", default=None
)

#: The context of the message currently being processed by a worker
#: thread.  ``None`` means no message is being processed.
_CURRENT_MESSAGE_CONTEXT: contextvars.ContextVar[Optional[dict[str, Any]]] = contextvars.ContextVar(
    "_CURRENT_MESSAGE_CONTEXT", default=None
)


def _snapshot(values: Mapping[str, Any]) -> dict[str, Any]:
    """Return an independent, encoding-checked copy of ``values``.

    The values are round-tripped through the configured encoder so that
    later mutation of the caller's mapping can never affect a captured
    context and so that non-encodable values fail fast with a clear
    error instead of surfacing later, when the message is published.
    """
    snapshot = dict(values)
    # Imported lazily to avoid an import cycle: message.py imports the
    # broker, which imports the middleware stack, which imports this
    # module.
    from .message import global_encoder

    encoder = global_encoder
    try:
        return encoder.decode(encoder.encode(snapshot))
    except Exception as e:
        # Encoders fail with different exception types (the JSON encoder
        # raises TypeError/ValueError, pickle raises PicklingError, ...),
        # so every failure is normalized into the explicit context error.
        raise MessageContextError(
            "Message context values must be encodable by the configured message encoder "
            f"({type(encoder).__name__}), but the following values could not be encoded: {snapshot!r}"
        ) from e


@contextmanager
def message_context(**values: Any) -> Iterator[None]:
    """Attach explicit context values to messages sent within a block.

    The values are captured and encoding-checked when the block is
    entered, so mutating the original objects afterwards (or running
    code on another thread) can never change messages already sent.
    Only the explicitly given keys are attached.

    Nested blocks override individual keys for their scope; when a block
    exits, the previous scope (including any overridden keys) is
    restored.

    Parameters:
      **values: The context values to attach.  Every value must be
        encodable by the configured message
        :class:`~dramatiq.encoder.Encoder`.

    Raises:
      MessageContextError: If any of the values cannot be encoded.

    Example::

      >>> with message_context(run_label="nightly"):
      ...     actor.send()
      ...     with message_context(run_label="adhoc"):
      ...         other_actor.send()  # sent with run_label="adhoc"
      ...     actor.send()  # sent with run_label="nightly"
    """
    snapshot = _snapshot(values)
    stack = _PRODUCER_CONTEXT.get() or []
    token = _PRODUCER_CONTEXT.set([*stack, snapshot])
    try:
        yield
    finally:
        _PRODUCER_CONTEXT.reset(token)


def get_message_context() -> dict[str, Any]:
    """Get the context of the message that is currently being sent or
    processed.

    Inside an actor this returns the values attached when the message
    was produced, merged with any ``message_context`` scopes opened
    around messages dispatched from within the actor.  Outside of
    message processing and sending this returns an empty mapping.

    The returned dictionary is a copy; mutating it never affects the
    current message or any other message.
    """
    merged: dict[str, Any] = {}

    # While a worker processes a message, the message's own context is
    # the inherited base.
    current = _CURRENT_MESSAGE_CONTEXT.get()
    if current is not None:
        merged.update(current)

    # Producer-side scopes are then applied in opening order so that
    # nested scopes override the individual keys they redefine, both
    # when producing new messages and when dispatching from an actor.
    for scope in _PRODUCER_CONTEXT.get() or ():
        merged.update(scope)

    return merged


def _get_ambient_message_context() -> dict[str, Any]:
    """Build the context mapping to stamp onto a newly built message."""
    context = get_message_context()
    # Round-trip the merged mapping once more so every message carries
    # its own independent copy and non-encodable values cannot reach
    # the broker through a swapped-in encoder.
    return _snapshot(context) if context else {}


def _set_current_message_context(context: Optional[Mapping[str, Any]]) -> Any:
    """Bind a message's context to the current worker thread.

    Returns a token that can be used to restore the previous binding.
    """
    return _CURRENT_MESSAGE_CONTEXT.set(dict(context) if context else {})


def _clear_current_message_context(token: Any) -> None:
    """Restore the binding that existed before a message was processed."""
    _CURRENT_MESSAGE_CONTEXT.reset(token)
