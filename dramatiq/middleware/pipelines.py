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

from collections.abc import Mapping

from ..errors import PipeResultHandoffError
from ..logging import get_logger
from .middleware import Middleware


class Pipelines(Middleware):
    """Middleware that lets you pipe actors together so that the
    output of one actor feeds into the input of another.

    Parameters:
      pipe_ignore(bool): When True, ignores the result of the previous
        actor in the pipeline.
      pipe_target(dict): A message representing the actor the current
        result should be fed into.
      pipe_result_kwargs(dict): A mapping of the *receiving* message's
        keyword argument names to the names of the fields to pull out
        of the previous actor's result.  When set, the previous
        result is mapped onto those keyword arguments instead of being
        appended as a positional argument.  Any keyword arguments the
        receiving message already carries are preserved.  The whole
        previous result is *not* also passed along.
    """

    def __init__(self):
        self.logger = get_logger(__name__, type(self))

    @property
    def actor_options(self):
        return {
            "pipe_ignore",
            "pipe_target",
            "pipe_result_kwargs",
        }

    def after_process_message(self, broker, message, *, result=None, exception=None):
        # Since Pipelines is a default middleware, this import has to
        # happen at runtime in order to avoid a cyclic dependency
        # from broker -> pipelines -> messages -> broker.
        from ..message import Message

        if exception is not None or message.failed:
            return

        actor = broker.get_actor(message.actor_name)
        message_data = message.options.get("pipe_target")
        if message_data is not None:
            next_message = Message(**message_data)
            pipe_ignore = next_message.options.get("pipe_ignore") or actor.options.get("pipe_ignore")
            pipe_result_kwargs = next_message.options.get("pipe_result_kwargs")

            if pipe_result_kwargs is not None:
                next_message = self._map_result_onto_message(broker, message, next_message, result, pipe_result_kwargs)
                if next_message is None:
                    # The handoff failed.  The downstream actor must
                    # never run, so there is nothing to enqueue.
                    return
            elif not pipe_ignore:
                next_message = next_message.copy(args=next_message.args + (result,))

            broker.enqueue(next_message, delay=next_message.options.get("delay"))

    def _map_result_onto_message(self, broker, message, next_message, result, pipe_result_kwargs):
        """Map ``result`` onto the receiving message's keyword
        arguments according to ``pipe_result_kwargs``.

        Returns the message to enqueue, or ``None`` when the handoff
        fails because the result isn't a mapping or is missing a
        required field.
        """
        if not isinstance(result, Mapping):
            handoff_error = PipeResultHandoffError(
                "Cannot apply `pipe_result_kwargs` %r to the result of %r: expected a "
                "mapping (e.g. a dict) but got %s instead. The downstream actor %r was "
                "not called." % (pipe_result_kwargs, str(message), type(result).__name__, next_message.actor_name)
            )
        else:
            missing = [field for field in pipe_result_kwargs.values() if field not in result]
            if missing:
                handoff_error = PipeResultHandoffError(
                    "Cannot apply `pipe_result_kwargs` %r to the result of %r: the result "
                    "is missing required field(s) %s. The downstream actor %r was not called."
                    % (pipe_result_kwargs, str(message), sorted(missing), next_message.actor_name)
                )
            else:
                # Only the mapped keywords are added; the rest of the
                # result is not passed along.  Keywords the message
                # already carries are left untouched (overlaps are
                # rejected up front when the pipeline is built).
                mapped_kwargs = {
                    target_kwarg: result[source_field] for target_kwarg, source_field in pipe_result_kwargs.items()
                }
                return next_message.copy(kwargs={**next_message.kwargs, **mapped_kwargs})

        self.logger.error("Pipeline handoff failed for %r.", str(message), exc_info=handoff_error)
        self._store_handoff_exception(broker, next_message, handoff_error)
        return None

    def _store_handoff_exception(self, broker, next_message, handoff_error):
        """Make the handoff error observable through the pipeline's
        result reading when a Results middleware is configured and the
        receiving message stores results.
        """
        from ..results.middleware import Results

        for middleware in broker.middleware:
            if isinstance(middleware, Results):
                store_results, result_ttl = middleware._lookup_options(broker, next_message)
                if store_results:
                    middleware.backend.store_exception(next_message, handoff_error, result_ttl)
                return
