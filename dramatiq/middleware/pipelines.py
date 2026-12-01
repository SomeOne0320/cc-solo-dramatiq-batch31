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

from .middleware import Middleware


class Pipelines(Middleware):
    """Middleware that lets you pipe actors together so that the
    output of one actor feeds into the input of another.

    Parameters:
      pipe_ignore(bool): When True, ignores the result of the previous
        actor in the pipeline.
      pipe_target(dict): A message representing the actor the current
        result should be fed into.
      pipe_failure_callbacks(list[dict]): Messages to enqueue when this
        message fails permanently.  These are set by
        :meth:`pipeline.add_failure_callback<dramatiq.pipeline.add_failure_callback>`
        and are not meant to be set by hand.
    """

    @property
    def actor_options(self):
        return {
            "pipe_ignore",
            "pipe_target",
        }

    def after_process_message(self, broker, message, *, result=None, exception=None):
        # Since Pipelines is a default middleware, this import has to
        # happen at runtime in order to avoid a cyclic dependency
        # from broker -> pipelines -> messages -> broker.
        from ..message import Message

        if message.failed:
            # A failed message is only terminal once the Retries
            # middleware has decided not to retry it (or another
            # middleware has failed it outright), at which point it
            # runs before this middleware in the after-process phase.
            self._run_failure_callbacks(broker, message, exception)
            return

        if exception is not None:
            # The message is going to be retried, so the failure isn't
            # final and the pipeline may still complete.
            return

        actor = broker.get_actor(message.actor_name)
        message_data = message.options.get("pipe_target")
        if message_data is not None:
            next_message = Message(**message_data)
            pipe_ignore = next_message.options.get("pipe_ignore") or actor.options.get("pipe_ignore")
            if not pipe_ignore:
                next_message = next_message.copy(args=next_message.args + (result,))

            broker.enqueue(next_message, delay=next_message.options.get("delay"))

    def after_skip_message(self, broker, message):
        # Skipped messages won't continue the pipeline.  If the skip
        # was also a failure (eg. AgeLimit), treat it like any other
        # terminal failure.
        if message.failed:
            self._run_failure_callbacks(broker, message, message._exception)

    def _run_failure_callbacks(self, broker, message, exception):
        callback_data_list = message.options.get("pipe_failure_callbacks")
        if not callback_data_list:
            return

        from ..message import Message

        exception = exception or message._exception
        if exception is not None:
            error_data = {
                "type": type(exception).__name__,
                "message": str(exception),
            }
        else:
            error_data = {
                "type": "Exception",
                "message": "The message failed without an exception.",
            }

        message_data = message.asdict()
        for callback_data in callback_data_list:
            callback_message = Message(**callback_data)
            callback_message = callback_message.copy(args=callback_message.args + (message_data, error_data))
            broker.enqueue(callback_message)
