# This file is a part of Dramatiq.
#
# Copyright (C) 2017,2018 CLEARTYPE SRL <bogdan@cleartype.io>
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

from ..common import current_millis
from ..logging import get_logger
from .middleware import Middleware, SkipMessage


class Deadline(Middleware):
    """Middleware that drops messages whose absolute deadline has
    passed before they are executed.

    Unlike :class:`~dramatiq.middleware.AgeLimit`, which measures a
    relative age from each message's own ``message_timestamp``, a
    deadline is an absolute point in time that is carried unchanged
    through retries, delays and pipeline steps.  Every message in a
    pipeline therefore shares the same deadline, so a quote window that
    has closed prevents late messages -- and their downstream steps --
    from running.

    Deadlines are UNIX timestamps in milliseconds, stored in the
    ``deadline`` message option.  The effective deadline is the earliest
    (smallest) of the per-message option and the per-actor option.

    Expired messages follow the same terminal-failure convention as
    age-limited messages: they are marked as failed, skipped without
    calling the actor and moved to the dead letter queue, and their
    pipeline targets are never enqueued.  Messages that have already
    started executing are not interrupted and finish according to the
    normal rules; the check only runs immediately before the actor is
    called.
    """

    def __init__(self) -> None:
        self.logger = get_logger(__name__, type(self))

    @property
    def actor_options(self):
        return {"deadline"}

    def before_process_message(self, broker, message):
        actor = broker.get_actor(message.actor_name)
        deadlines = [
            option
            for option in (message.options.get("deadline"), actor.options.get("deadline"))
            if isinstance(option, (int, float))
        ]
        if not deadlines:
            return

        deadline = min(deadlines)
        if current_millis() >= deadline:
            self.logger.warning("Message %r has missed its deadline (%d).", message.message_id, deadline)
            message.fail()
            raise SkipMessage("Message deadline exceeded")
