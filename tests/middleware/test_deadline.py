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

import pytest

import dramatiq
from dramatiq.broker import MessageProxy
from dramatiq.middleware import Deadline, SkipMessage


def test_messages_without_a_deadline_are_ignored(stub_broker, fake_clock):
    # Given that I have an actor
    calls = []

    @dramatiq.actor
    def do_work():
        calls.append(1)

    # When I build a message without a deadline
    message = MessageProxy(do_work.message())

    # And the Deadline middleware processes it
    middleware = Deadline()
    middleware.before_process_message(stub_broker, message)

    # Then it should not be marked as failed or skipped
    assert not message.failed
    assert calls == []


def test_messages_that_have_not_reached_their_deadline_are_processed(stub_broker, fake_clock):
    # Given that I have an actor
    @dramatiq.actor
    def do_work():
        pass

    # When I build a message whose deadline is in the future
    message = MessageProxy(do_work.message_with_options(deadline=fake_clock.now_millis + 1000))

    # And the Deadline middleware processes it
    Deadline().before_process_message(stub_broker, message)

    # Then it should not be marked as failed or skipped
    assert not message.failed


def test_messages_that_have_reached_their_deadline_are_skipped(stub_broker, fake_clock):
    # Given that I have an actor
    @dramatiq.actor
    def do_work():
        pass

    # When I build a message whose deadline has passed exactly
    message = MessageProxy(do_work.message_with_options(deadline=fake_clock.now_millis))

    # And the Deadline middleware processes it
    # Then the message should be marked as failed and skipped
    with pytest.raises(SkipMessage):
        Deadline().before_process_message(stub_broker, message)

    assert message.failed


def test_the_earliest_of_actor_and_message_deadlines_applies(stub_broker, fake_clock):
    # Given that I have an actor with a far-away deadline
    @dramatiq.actor(deadline=fake_clock.now_millis + 10_000)
    def do_work():
        pass

    # When a message carries an earlier, already-expired deadline
    message = MessageProxy(do_work.message_with_options(deadline=fake_clock.now_millis - 1))

    # Then that earlier deadline wins and the message is skipped
    with pytest.raises(SkipMessage):
        Deadline().before_process_message(stub_broker, message)

    assert message.failed


def test_actor_level_deadlines_expire_messages(stub_broker, fake_clock):
    # Given that I have an actor whose deadline has already passed
    @dramatiq.actor(deadline=fake_clock.now_millis - 1)
    def do_work():
        pass

    # When a message without its own deadline is processed
    message = MessageProxy(do_work.message())

    # Then the actor-level deadline should skip it
    with pytest.raises(SkipMessage):
        Deadline().before_process_message(stub_broker, message)

    assert message.failed


def test_deadline_is_an_actor_option():
    # The deadline option has to be declared so it can be configured
    # both on actors and on individual messages.
    assert "deadline" in Deadline().actor_options
