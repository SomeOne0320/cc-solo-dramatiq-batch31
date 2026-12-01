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

import threading

import dramatiq
from dramatiq import pipeline


def join_queue(stub_broker, stub_worker, queue_name="default"):
    stub_broker.join(queue_name, timeout=10_000, fail_fast=False)
    stub_worker.join()


def test_worker_processes_messages_without_a_deadline_as_before(stub_broker, stub_worker, fake_clock):
    # Given that I have an actor and a database of runs
    runs = []

    @dramatiq.actor
    def do_work(x):
        runs.append(x)

    # When I send an old-style message without any deadline and move the clock far into the future
    do_work.send("legacy")
    fake_clock.advance(60_000)

    join_queue(stub_broker, stub_worker)

    # Then the message still runs
    assert runs == ["legacy"]
    assert stub_broker.dead_letters == []


def test_message_level_deadline_is_enforced_by_the_worker(stub_broker, stub_worker, fake_clock):
    # Given that I have an actor and a database of runs
    runs = []

    @dramatiq.actor
    def do_work():
        runs.append(1)

    # When I send a message whose deadline has already passed
    do_work.send_with_options(deadline=fake_clock.now_millis - 1)

    join_queue(stub_broker, stub_worker)

    # Then the actor is never called and the message ends up in the dead letter queue
    assert runs == []
    assert len(stub_broker.dead_letters) == 1
    assert stub_broker.dead_letters[0].options["deadline"] == fake_clock.now_millis - 1


def test_one_message_in_a_batch_makes_the_deadline_while_expired_pipelines_never_run(
    stub_broker, stub_worker, fake_clock
):
    # Given that I have two pipeline stages and a database of runs
    runs = []

    @dramatiq.actor
    def stage(x):
        runs.append(("stage", x))
        return x

    @dramatiq.actor
    def finish(x):
        runs.append(("finish", x))

    # When I enqueue two pipelines in the same batch, one of them with
    # an open deadline and the other one already expired
    open_deadline = fake_clock.now_millis + 10_000
    (stage.message("on-time") | finish.message()).run(deadline=open_deadline)
    (stage.message("too-late") | finish.message()).run(deadline=fake_clock.now_millis - 1)

    join_queue(stub_broker, stub_worker)

    # Then the pipeline that made the deadline runs end to end
    assert ("stage", "on-time") in runs
    assert ("finish", "on-time") in runs

    # And the expired pipeline never calls either of its stages
    assert all(value != "too-late" for _, value in runs)

    # And only the expired first stage is dead-lettered; its next step
    # was never scheduled, so nothing under "finish" is dead-lettered
    dead_lettered_stage = [m for m in stub_broker.dead_letters if m.actor_name == "stage"]
    assert len(dead_lettered_stage) == 1
    assert dead_lettered_stage[0].args == ("too-late",)
    assert all(m.actor_name != "finish" for m in stub_broker.dead_letters)


def test_pipeline_run_applies_the_deadline_to_every_message_and_its_pipe_target(stub_broker, fake_clock):
    # Given that I have an actor
    @dramatiq.actor
    def step():
        pass

    # When I run a pipeline with a deadline
    pipe = pipeline([step.message(), step.message()])
    deadline = fake_clock.now_millis + 1000
    pipe.run(deadline=deadline)

    # Then every message in the chain carries that deadline
    assert all(message.options["deadline"] == deadline for message in pipe.messages)

    # And the embedded pipe target carries it as well so downstream
    # steps keep enforcing it after being decoded by a worker
    pipe_target = pipe.messages[0].options["pipe_target"]
    assert pipe_target["options"]["deadline"] == deadline

    # And the enqueued message carries it too
    enqueued = stub_broker.queues["default"].get_nowait()
    from dramatiq import Message

    assert Message.decode(enqueued).options["deadline"] == deadline


def test_pipeline_run_keeps_a_messages_own_earlier_deadline(stub_broker, fake_clock):
    # Given that I have an actor
    @dramatiq.actor
    def step():
        pass

    # And a pipeline whose first message already has an earlier deadline
    earlier = fake_clock.now_millis + 500
    later = fake_clock.now_millis + 1000
    pipe = step.message_with_options(deadline=earlier) | step.message()

    # When I run the pipeline with a later deadline
    pipe.run(deadline=later)

    # Then the first message keeps its own earlier deadline while the
    # second one receives the pipeline-level deadline
    assert pipe.messages[0].options["deadline"] == earlier
    assert pipe.messages[1].options["deadline"] == later
    assert pipe.messages[0].options["pipe_target"]["options"]["deadline"] == later

    # And running it again with an even earlier deadline tightens both
    pipe.run(deadline=earlier - 100)
    assert all(message.options["deadline"] == earlier - 100 for message in pipe.messages)


def test_delayed_messages_that_expire_while_delayed_never_execute(stub_broker, stub_worker, fake_clock):
    # Given that I have an actor and a database of runs
    runs = []

    @dramatiq.actor
    def do_work():
        runs.append(1)

    # When I enqueue a message that is delayed past its own deadline
    do_work.send_with_options(delay=1000, deadline=fake_clock.now_millis + 500)

    # And the controllable clock moves beyond both the ETA and the deadline
    fake_clock.advance(2000)

    join_queue(stub_broker, stub_worker)

    # Then the message is skipped without ever calling the actor
    assert runs == []
    assert len(stub_broker.dead_letters) == 1


def test_retries_carry_the_original_deadline_and_stop_retrying_once_it_passes(stub_broker, stub_worker, fake_clock):
    # Given that I have an actor that asks to be retried without a delay
    first_attempt = threading.Event()
    release = threading.Event()
    attempts = []

    @dramatiq.actor(max_retries=5)
    def flaky():
        attempts.append(fake_clock.now_millis)
        if not first_attempt.is_set():
            # Hold the first attempt until the test has moved the clock
            # past the deadline, then fail so a retry is scheduled.
            first_attempt.set()
            release.wait(timeout=10)
        raise dramatiq.Retry("try again", delay=0)

    # When I send it a message with a short deadline
    deadline = fake_clock.now_millis + 1000
    flaky.send_with_options(deadline=deadline)

    # Then the first attempt starts while the deadline is still open
    assert first_attempt.wait(timeout=5)
    assert len(attempts) == 1

    # When the clock moves past the deadline and the attempt is released
    fake_clock.advance(5000)
    release.set()

    join_queue(stub_broker, stub_worker)

    # Then the zero-delay retry, which carries the original deadline, is
    # skipped before the actor is called and never retried again
    assert len(attempts) == 1
    assert len(stub_broker.dead_letters) == 1
    dead_letter = stub_broker.dead_letters[0]
    assert dead_letter.options["deadline"] == deadline
    assert dead_letter.failed


def test_a_step_already_running_finishes_even_if_the_deadline_passes_while_it_runs(
    stub_broker, stub_worker, fake_clock
):
    # Given that I have a slow first stage and a fast second stage
    started = threading.Event()
    release = threading.Event()
    completed = []

    @dramatiq.actor
    def slow_step():
        started.set()
        release.wait(timeout=10)
        completed.append("slow")

    @dramatiq.actor
    def next_step():
        completed.append("next")

    # When I run a pipeline whose deadline passes while the first stage is running
    (slow_step.message() | next_step.message()).run(deadline=fake_clock.now_millis + 1000)
    assert started.wait(timeout=5)
    fake_clock.advance(5000)
    release.set()

    join_queue(stub_broker, stub_worker)

    # Then the in-flight stage still completes normally
    assert "slow" in completed

    # But its downstream step, scheduled after the deadline, is skipped
    assert "next" not in completed
    assert any(m.actor_name == "next_step" for m in stub_broker.dead_letters)


def test_relative_age_limits_still_work_alongside_deadlines(stub_broker, stub_worker, fake_clock):
    # Given that I have an actor and a database of runs
    runs = []

    @dramatiq.actor
    def do_work():
        runs.append(1)

    # When a message exceeds its relative max_age while its deadline remains open
    do_work.send_with_options(max_age=100, deadline=fake_clock.now_millis + 10_000)
    fake_clock.advance(200)

    join_queue(stub_broker, stub_worker)

    # Then the existing age-limit convention still skips it
    assert runs == []
    assert len(stub_broker.dead_letters) == 1


def test_an_expired_deadline_skips_even_when_the_age_limit_is_open(stub_broker, stub_worker, fake_clock):
    # Given that I have an actor and a database of runs
    runs = []

    @dramatiq.actor
    def do_work():
        runs.append(1)

    # When a message has plenty of relative age left but an already-expired deadline
    do_work.send_with_options(max_age=10_000, deadline=fake_clock.now_millis - 1)

    join_queue(stub_broker, stub_worker)

    # Then it is skipped anyway
    assert runs == []
    assert len(stub_broker.dead_letters) == 1


def test_deadlines_survive_message_encoding(stub_broker, fake_clock):
    # Given that I have an actor
    @dramatiq.actor
    def do_work():
        pass

    # When I build a message with a deadline and encode/decode it
    deadline = fake_clock.now_millis + 1000
    message = do_work.message_with_options(deadline=deadline)
    from dramatiq import Message

    decoded = Message.decode(message.encode())

    # Then the deadline round-trips through the encoder
    assert decoded.options["deadline"] == deadline
    assert decoded.message_timestamp == fake_clock.now_millis
