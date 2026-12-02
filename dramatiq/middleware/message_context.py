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

from __future__ import annotations

from typing import TYPE_CHECKING

from ..message_context import (
    MESSAGE_CONTEXT_OPTION,
    MessageContextError,
    _clear_current_message_context,
    _get_ambient_message_context,
    _set_current_message_context,
    _snapshot,
)
from .middleware import Middleware

if TYPE_CHECKING:
    from ..broker import Broker, MessageProxy


class MessageContext(Middleware):
    """Middleware that carries explicit, encodable context on messages.

    This middleware is enabled by default.  Producers attach context
    with the :class:`~dramatiq.message_context.message_context` context
    manager and actors read it back with
    :func:`~dramatiq.message_context.get_message_context`.

    The middleware has two responsibilities:

    * Before a message is enqueued it stamps any ambient context that
      has not already been attached to the message and re-validates the
      attached values against the configured encoder, guaranteeing that
      non-encodable values raise :class:`~dramatiq.MessageContextError`
      before anything is published.
    * While a message is processed it exposes that message's context to
      the actor (including async actors) and restores the previous
      binding afterwards, so worker threads and the shared event loop
      can never leak context from one message into the next.
    """

    def before_enqueue(self, broker: Broker, message, delay: int) -> None:
        existing = message.options.get(MESSAGE_CONTEXT_OPTION)
        if existing is None:
            context = _get_ambient_message_context()
            if context:
                message.options[MESSAGE_CONTEXT_OPTION] = context
        elif isinstance(existing, dict):
            if existing:
                # Re-validate (and detach from the caller's objects) so
                # that hand-built messages cannot smuggle non-encodable
                # values past the publish boundary.
                message.options[MESSAGE_CONTEXT_OPTION] = _snapshot(existing)
        else:
            raise MessageContextError(
                f"Message context must be a mapping of encodable values, got {type(existing).__name__}: {existing!r}"
            )

    def before_process_message(self, broker: Broker, message: MessageProxy) -> None:
        context = message.options.get(MESSAGE_CONTEXT_OPTION)
        # Foreign producers could theoretically enqueue a malformed
        # context; ignore anything that isn't a mapping rather than
        # failing the whole message, but always leave a token behind so
        # the after hooks can reset the binding.
        if not isinstance(context, dict):
            context = {}
        # The token is kept on the message rather than on this
        # middleware because the same middleware instance is shared by
        # every worker thread while the token is bound to the thread
        # (and copied context) processing this specific message.
        message._message_context_token = _set_current_message_context(context)

    def after_process_message(
        self,
        broker: Broker,
        message: MessageProxy,
        *,
        result=None,
        exception=None,
    ) -> None:
        _clear_current_message_context(message._message_context_token)
        del message._message_context_token

    def after_skip_message(self, broker: Broker, message: MessageProxy) -> None:
        _clear_current_message_context(message._message_context_token)
        del message._message_context_token
