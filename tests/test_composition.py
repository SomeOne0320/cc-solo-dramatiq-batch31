from __future__ import annotations

import time
from threading import Condition, Event

import pytest

import dramatiq
from dramatiq import group, middleware, pipeline
from dramatiq.middleware import GroupCallbacks
from dramatiq.results import Results, ResultTimeout


def wait_until(predicate, *, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return predicate()


def test_messages_can_be_piped(stub_broker):
    # Given an actor that adds two numbers together
    @dramatiq.actor
    def add(x, y):
        return x + y

    # When I pipe some messages intended for that actor together
    pipe = add.message(1, 2) | add.message(3) | add.message(4)

    # Then I should get back a pipeline object
    assert isinstance(pipe, pipeline)

    # And each message in the pipeline should reference the next message in line
    assert pipe.messages[0].options["pipe_target"] == pipe.messages[1].asdict()
    assert pipe.messages[1].options["pipe_target"] == pipe.messages[2].asdict()
    assert "pipe_target" not in pipe.messages[2].options


def test_pipelines_flatten_child_pipelines(stub_broker):
    # Given an actor that adds two numbers together
    @dramatiq.actor
    def add(x, y):
        return x + y

    # When I pipe a message intended for that actor and another pipeline together
    pipe = pipeline([add.message(1, 2), add.message(3) | add.message(4), add.message(5)])

    # Then the inner pipeline should be flattened into the outer pipeline
    assert len(pipe) == 4
    assert pipe.messages[0].args == (1, 2)
    assert pipe.messages[1].args == (3,)
    assert pipe.messages[2].args == (4,)
    assert pipe.messages[3].args == (5,)


def test_pipe_ignore_applies_to_receiving_message(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    @dramatiq.actor(store_results=True)
    def return_args(*args):
        return args

    # When I compose pipe of three messages with pipe_ignore option on second message
    pipe = (
        return_args.message(1) | return_args.message_with_options(pipe_ignore=True, args=(2,)) | return_args.message(3)
    )

    # And then run and wait for it to complete
    pipe.run()
    stub_broker.join(return_args.queue_name)
    results = list(pipe.get_results())

    # The then result of the first message should NOT be passed as
    # argument to the second message and the result of the second
    # message should be passed as argument to the third message.
    assert results == [[1], [2], [3, [2]]]


def test_pipeline_results_can_be_retrieved(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that adds two numbers together and stores the result
    @dramatiq.actor(store_results=True)
    def add(x, y):
        return x + y

    # When I pipe some messages intended for that actor together and run the pipeline
    pipe = add.message(1, 2) | (add.message(3) | add.message(4))
    pipe.run()

    # Then the pipeline result should be the sum of 1, 2, 3 and 4
    assert pipe.get_result(block=True) == 10

    # And I should be able to retrieve individual results
    assert list(pipe.get_results()) == [3, 6, 10]


def test_pipeline_results_respect_timeouts(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that waits some amount of time then doubles that amount
    @dramatiq.actor(store_results=True)
    def wait(n):
        time.sleep(n)
        return n * 2

    # When I pipe some messages intended for that actor together and run the pipeline
    pipe = wait.message(1) | wait.message() | wait.message()
    pipe.run()

    # And get the results with a lower timeout than the tasks can complete in
    # Then a ResultTimeout error should be raised
    with pytest.raises(ResultTimeout):
        for _ in pipe.get_results(block=True, timeout=1000):
            pass


def test_pipelines_expose_completion_stats(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that waits some amount of time
    condition = Condition()

    @dramatiq.actor(store_results=True)
    def wait(n):
        time.sleep(n)
        with condition:
            condition.notify_all()
            return n

    # When I pipe some messages intended for that actor together and run the pipeline
    pipe = wait.message(1) | wait.message()
    pipe.run()

    # Then every time a job in the pipeline completes, the completed_count should increase
    for count in range(1, len(pipe) + 1):
        with condition:
            condition.wait(2)
            time.sleep(0.1)  # give the worker time to set the result
            assert pipe.completed_count == count

    # Finally, completed should be true
    assert pipe.completed


def test_pipelines_can_be_incomplete(stub_broker, result_backend):
    # Given that I am not running a worker
    # And I have a result backend
    stub_broker.add_middleware(Results(backend=result_backend))

    # And I have an actor that does nothing
    @dramatiq.actor(store_results=True)
    def do_nothing():
        return None

    # And I've run a pipeline
    pipe = do_nothing.message() | do_nothing.message_with_options(pipe_ignore=True)
    pipe.run()

    # When I check if the pipeline has completed
    # Then it should return False
    assert not pipe.completed


def test_groups_execute_jobs_in_parallel(stub_broker, stub_worker, result_backend):
    # Given that I have a result backend
    stub_broker.add_middleware(Results(backend=result_backend))

    # And I have an actor that sleeps for 100ms
    @dramatiq.actor(store_results=True)
    def wait():
        time.sleep(0.1)

    # When I group multiple of these actors together and run them
    t = time.monotonic()
    g = group([wait.message() for _ in range(5)])
    g.run()

    # And wait on the group to complete
    results = list(g.get_results(block=True))

    # Then the total elapsed time should be less than 500ms
    assert time.monotonic() - t <= 0.5

    # And I should get back as many results as there were jobs in the group
    assert len(results) == len(g)

    # And the group should be completed
    assert g.completed


def test_groups_execute_inner_groups(stub_broker, stub_worker, result_backend):
    # Given that I have a result backend
    stub_broker.add_middleware(Results(backend=result_backend))

    # And I have an actor that sleeps for 100ms
    @dramatiq.actor(store_results=True)
    def wait():
        time.sleep(0.1)

    # When I group multiple groups inside one group and run it
    t = time.monotonic()
    g = group(group(wait.message() for _ in range(2)) for _ in range(3))
    g.run()

    # And wait on the group to complete
    results = list(g.get_results(block=True))

    # Then the total elapsed time should be less than 500ms
    assert time.monotonic() - t <= 0.5

    # And I should get back 3 results each with 2 results inside it
    assert results == [[None, None]] * 3

    # And the group should be completed
    assert g.completed


def test_groups_can_time_out(stub_broker, stub_worker, result_backend):
    # Given that I have a result backend
    stub_broker.add_middleware(Results(backend=result_backend))

    # And I have an actor that sleeps for 300ms
    @dramatiq.actor(store_results=True)
    def wait():
        time.sleep(0.3)

    # When I group a few jobs together and run it
    g = group(wait.message() for _ in range(2))
    g.run()

    # And wait for the group to complete with a timeout
    # Then a ResultTimeout error should be raised
    with pytest.raises(ResultTimeout):
        g.wait(timeout=100)

    # And the group should not be completed
    assert not g.completed


def test_groups_expose_completion_stats(stub_broker, stub_worker, result_backend):
    # Given that I have a result backend
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that waits some amount of time
    condition = Condition()

    @dramatiq.actor(store_results=True)
    def wait(n):
        time.sleep(n)
        with condition:
            condition.notify_all()
            return n

    # When I group messages of varying durations together and run the group
    g = group(wait.message(n) for n in range(1, 4))
    g.run()

    # Then every time a job in the group completes, the completed_count should increase
    for count in range(1, len(g) + 1):
        with condition:
            condition.wait(5)
            time.sleep(0.1)  # give the worker time to set the result
            assert g.completed_count == count

    # Finally, completed should be true
    assert g.completed


def test_groups_completion_count_works_for_tasks_finishing_out_of_order(stub_broker, stub_worker, result_backend):
    # Regression test for https://github.com/Bogdanp/dramatiq/issues/452

    # Given that I have a result backend
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that waits some amount of time, before notifying the Condition
    condition = Condition()

    @dramatiq.actor(store_results=True)
    def wait(n):
        time.sleep(n)
        with condition:
            condition.notify_all()
            return n

    # When I group messages of varying durations together and run the group.
    # NOTE the durations ensure the jobs finish in a different order to what they are in the group.
    g = group(wait.message(t) for t in [3.5, 1, 2.2])
    g.run()

    # Then every time a job in the group completes, the completed_count should increase by 1
    for count in [1, 2, 3]:
        with condition:
            condition.wait(5)
            time.sleep(0.1)  # give the worker time to set the result
            assert g.completed_count == count

    # Finally, completed should be true
    assert g.completed


def test_pipeline_does_not_continue_to_next_actor_when_message_is_marked_as_failed(stub_broker, stub_worker):
    # Given that I have an actor that fails messages
    class FailMessageMiddleware(middleware.Middleware):
        def after_process_message(self, broker, message, *, result=None, exception=None):
            message.fail()

    stub_broker.add_middleware(FailMessageMiddleware())

    has_run = False

    @dramatiq.actor
    def do_nothing():
        pass

    @dramatiq.actor
    def should_never_run():
        nonlocal has_run
        has_run = True

    # When I pipe some messages intended for that actor together and run the pipeline
    pipe = do_nothing.message_with_options(pipe_ignore=True) | should_never_run.message()
    pipe.run()

    stub_broker.join(should_never_run.queue_name, timeout=10 * 1000, fail_fast=False)
    stub_worker.join()

    # Then the second message in the pipe should never have run
    assert not has_run


def test_pipeline_respects_own_delay(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that adds two numbers together
    @dramatiq.actor(store_results=True)
    def add(x, y):
        return x + y

    # When I pipe some messages intended for that actor together and run the pipeline with a delay
    pipe = add.message(1, 2) | add.message(3)
    pipe.run(delay=10000)

    # And get the results with a lower timeout than the the pipeline is delayed by
    # Then a ResultTimeout error should be raised
    with pytest.raises(ResultTimeout):
        for _ in pipe.get_results(block=True, timeout=100):
            pass


def test_pipeline_respects_delay_of_first_message(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that adds two numbers together
    @dramatiq.actor(store_results=True)
    def add(x, y):
        return x + y

    # When I pipe some messages intended for that actor together, where first message is delayed and run the pipeline
    pipe = add.message_with_options(args=(1, 2), delay=10000) | add.message(3)
    pipe.run()

    # And get the results with a lower timeout than the first message's delay
    # Then a ResultTimeout error should be raised
    with pytest.raises(ResultTimeout):
        for _ in pipe.get_results(block=True, timeout=100):
            pass


def test_pipeline_respects_delay_of_second_message(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that adds two numbers together
    @dramatiq.actor(store_results=True)
    def add(x, y):
        return x + y

    # When I pipe some messages intended for that actor together, where second message is delayed and run the pipeline
    pipe = add.message(1, 2) | add.message_with_options(args=(3,), delay=10000)
    pipe.run()

    # And get the results with a lower timeout than the second message's delay
    # Then a ResultTimeout error should be raised
    with pytest.raises(ResultTimeout):
        for _ in pipe.get_results(block=True, timeout=100):
            pass


def test_pipeline_respects_bigger_of_first_messages_and_pipelines_delay(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that adds two numbers together
    @dramatiq.actor(store_results=True)
    def add(x, y):
        return x + y

    # When I pipe some messages intended for that actor together, first of which is delayed
    # And the pipeline is delayed with a bigger value than the first message, and run the pipeline
    pipe = add.message_with_options(args=(1, 2), delay=100) | add.message(3)
    pipe.run(delay=10000)

    # And get the results with a higher timeout than first message's delay, but lower than pipeline's delay
    # Then a ResultTimeout error should be raised
    with pytest.raises(ResultTimeout):
        for _ in pipe.get_results(block=True, timeout=300):
            pass


def test_groups_can_have_completion_callbacks(stub_broker, stub_worker, rate_limiter_backend):
    # Given that I have a rate limiter backend
    # And I've added the GroupCallbacks middleware to my broker
    stub_broker.add_middleware(GroupCallbacks(rate_limiter_backend))

    do_nothing_times = []
    finalize_times = []
    finalized = Event()

    @dramatiq.actor
    def do_nothing():
        do_nothing_times.append(time.monotonic())

    @dramatiq.actor
    def finalize(n):
        assert n == 42
        finalize_times.append(time.monotonic())
        finalized.set()

    # When I group together some messages with a completion callback
    g = group(do_nothing.message() for n in range(5))
    g.add_completion_callback(finalize.message(42))
    g.run()

    # And wait for the callback to be callled
    finalized.wait(timeout=30)

    # Then all the messages in the group should run
    assert len(do_nothing_times) == 5

    # And the callback
    assert len(finalize_times) == 1

    # And the callback should run after all the messages
    assert sorted(do_nothing_times)[-1] <= finalize_times[0]


def test_groups_with_completion_callbacks_fail_unless_group_callbacks_is_set_up(stub_broker, stub_worker):
    # Given that I haven't set up GroupCallbacks
    @dramatiq.actor
    def do_nothing():
        pass

    @dramatiq.actor
    def finalize(n):
        pass

    # When I group together some messages with a completion callback
    g = group(do_nothing.message() for n in range(5))
    g.add_completion_callback(finalize.message(42))

    # And run the group
    # Then a RuntimeError should be raised
    with pytest.raises(RuntimeError):
        g.run()


def test_groups_of_pipelines_can_have_completion_callbacks(stub_broker, stub_worker, rate_limiter_backend):
    # Given that I have a rate limiter backend
    # And I've added the GroupCallbacks middleware to my broker
    stub_broker.add_middleware(GroupCallbacks(rate_limiter_backend))

    do_nothing_times = []
    finalize_times = []
    finalized = Event()

    @dramatiq.actor
    def do_nothing(_):
        do_nothing_times.append(time.monotonic())

    @dramatiq.actor
    def finalize(n):
        assert n == 42
        finalize_times.append(time.monotonic())
        finalized.set()

    # When I group together some messages with a completion callback
    g = group([do_nothing.message(1) | do_nothing.message(), do_nothing.message(1)])
    g.add_completion_callback(finalize.message(42))
    g.run()

    # And wait for the callback to be callled
    finalized.wait(timeout=30)

    # Then all the messages in the group should run
    assert len(do_nothing_times) == 3

    # And the callback
    assert len(finalize_times) == 1

    # And the callback should run after all the messages
    assert sorted(do_nothing_times)[-1] <= finalize_times[0]


def test_pipeline_failure_callback_runs_when_a_middle_step_fails(stub_broker, stub_worker):
    # Given a pipeline whose middle step fails permanently
    ran = []

    @dramatiq.actor
    def first():
        ran.append("first")

    @dramatiq.actor(max_retries=0)
    def middle(*args):
        raise RuntimeError("middle boom")

    @dramatiq.actor
    def last(*args):
        ran.append("last")

    failures = []

    @dramatiq.actor
    def record_failure(message_data, error_data):
        failures.append((message_data["actor_name"], error_data["message"]))

    pipe = first.message() | middle.message() | last.message()
    pipe.add_failure_callback(record_failure.message())
    pipe.run()

    stub_broker.join(first.queue_name, fail_fast=False)
    stub_broker.join(record_failure.queue_name, fail_fast=False)
    stub_worker.join()

    # Then only the steps before the failure should have run
    assert ran == ["first"]

    # And the callback should identify the middle step and its error
    assert failures == [("middle", "middle boom")]


def test_pipeline_failure_callbacks_are_preserved_inside_groups(stub_broker, stub_worker, rate_limiter_backend):
    # Given a broker with the GroupCallbacks middleware
    stub_broker.add_middleware(GroupCallbacks(rate_limiter_backend))

    @dramatiq.actor(max_retries=0)
    def fail():
        raise RuntimeError("grouped boom")

    @dramatiq.actor
    def sink(*args):
        pass

    failures = []

    @dramatiq.actor
    def record_failure(message_data, error_data):
        failures.append(message_data["actor_name"])

    finalized = Event()

    @dramatiq.actor
    def finalize():
        finalized.set()

    # When I put a pipeline with a failure callback in a group that
    # also has a completion callback
    pipe = fail.message() | sink.message()
    pipe.add_failure_callback(record_failure.message())

    g = group([pipe])
    g.add_completion_callback(finalize.message())
    g.run()

    # Then the failure callback runs even though the pipeline is nested
    stub_broker.join(fail.queue_name, fail_fast=False)
    stub_broker.join(record_failure.queue_name, fail_fast=False)
    stub_worker.join()

    assert failures == [fail.actor_name]

    # And the group completion callback is not run because the group
    # did not complete successfully
    assert not finalized.is_set()


def test_pipeline_failure_callback_runs_when_the_last_step_fails(stub_broker, stub_worker):
    # Given an actor that fails permanently and has no next step
    @dramatiq.actor(max_retries=0)
    def fail():
        raise RuntimeError("last step boom")

    failures = []

    @dramatiq.actor
    def record_failure(message_data, error_data):
        failures.append((message_data["actor_name"], error_data["message"]))

    # When I register a failure callback and run a one-step pipeline
    pipe = pipeline([fail.message()])
    pipe.add_failure_callback(record_failure.message())
    pipe.run()

    stub_broker.join(fail.queue_name, fail_fast=False)
    stub_broker.join(record_failure.queue_name, fail_fast=False)
    stub_worker.join()

    # Then the callback should have run for the last step
    assert failures == [(fail.actor_name, "last step boom")]


def test_pipeline_failure_callback_runs_when_retries_are_exhausted(stub_broker, stub_worker):
    # Given an actor that always fails and has one retry
    attempts = []

    @dramatiq.actor(max_retries=1, min_backoff=1, max_backoff=1)
    def fail():
        attempts.append(1)
        raise RuntimeError("the original failure")

    # And an actor that records the failures it is told about
    failures = []

    @dramatiq.actor
    def record_failure(message_data, error_data):
        failures.append((message_data, error_data))

    # And an actor that should never run because the pipeline stops
    ran = []

    @dramatiq.actor
    def never_run(*args):
        ran.append(1)

    # When I register a failure callback on a pipeline whose first
    # step fails for good, and run it
    pipe = fail.message() | never_run.message()
    pipe.add_failure_callback(record_failure.message())
    pipe.run()

    stub_broker.join(fail.queue_name, fail_fast=False)
    stub_broker.join(record_failure.queue_name, fail_fast=False)
    stub_worker.join()

    # Then the actor should have been retried once
    assert len(attempts) == 2

    # And the rest of the pipeline should not have run
    assert ran == []

    # And the callback should have run exactly once
    assert len(failures) == 1

    # And it should have received the failed message and the reason
    message_data, error_data = failures[0]
    assert message_data["actor_name"] == fail.actor_name
    assert message_data["message_id"]
    assert error_data == {"type": "RuntimeError", "message": "the original failure"}


def test_pipeline_failure_callback_runs_when_retries_are_not_needed(stub_broker, stub_worker):
    # Given an actor that isn't retried because its exception is in throws
    attempts = []

    @dramatiq.actor(max_retries=10, throws=(ValueError,))
    def fail():
        attempts.append(1)
        raise ValueError("not retryable")

    # And an actor that records the failures it is told about
    failures = []

    @dramatiq.actor
    def record_failure(message_data, error_data):
        failures.append(error_data)

    # When I register a failure callback and run the pipeline
    pipe = fail.message() | fail.message_with_options(pipe_ignore=True)
    pipe.add_failure_callback(record_failure.message())
    pipe.run()

    stub_broker.join(fail.queue_name, fail_fast=False)
    stub_broker.join(record_failure.queue_name, fail_fast=False)
    stub_worker.join()

    # Then the actor should only have been tried once
    assert len(attempts) == 1

    # And the callback should have run once, for the first step only
    assert failures == [{"type": "ValueError", "message": "not retryable"}]


def test_pipeline_failure_callback_does_not_run_when_a_retry_succeeds(stub_broker, stub_worker):
    # Given an actor that fails once and then succeeds
    attempts = []

    @dramatiq.actor(max_retries=2, min_backoff=1, max_backoff=1)
    def eventually_succeeds():
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("transient failure")

    # And an actor that records failures
    failures = []

    @dramatiq.actor
    def record_failure(message_data, error_data):
        failures.append(error_data)

    # And an actor at the end of the pipeline
    completed = []

    @dramatiq.actor
    def finish(result):
        completed.append(result)

    # When I register a failure callback and run the pipeline
    pipe = eventually_succeeds.message() | finish.message()
    pipe.add_failure_callback(record_failure.message())
    pipe.run()

    stub_broker.join(eventually_succeeds.queue_name, fail_fast=False)
    stub_broker.join(finish.queue_name, fail_fast=False)
    stub_worker.join()

    # Then the actor should have been retried and succeeded
    assert len(attempts) == 2

    # And the pipeline should have completed
    assert completed == [None]

    # And the failure callback should never have run
    assert failures == []


def test_pipeline_failure_callback_does_not_affect_independent_messages(stub_broker, stub_worker):
    # Given an actor that always fails without retries
    @dramatiq.actor(max_retries=0)
    def fail():
        raise RuntimeError("boom")

    # And an actor that records failures
    failures = []

    @dramatiq.actor
    def record_failure(message_data, error_data):
        failures.append(error_data)

    @dramatiq.actor
    def sink(*args):
        pass

    # When I register a callback on a pipeline, and then send the same
    # actor a message directly, outside of the pipeline
    pipe = fail.message() | sink.message()
    pipe.add_failure_callback(record_failure.message())
    pipe.run()
    stub_broker.join(fail.queue_name, fail_fast=False)
    stub_broker.join(record_failure.queue_name, fail_fast=False)
    stub_worker.join()

    # Then the callback should have run for the pipeline
    assert len(failures) == 1
    failures.clear()

    # And the message I send directly should not have a callback
    fail.send()
    stub_broker.join(fail.queue_name, fail_fast=False)
    stub_worker.join()
    assert failures == []


def test_pipeline_failure_callbacks_are_preserved_when_pipelines_are_composed(stub_broker, stub_worker):
    # Given an actor that always fails
    @dramatiq.actor(max_retries=0)
    def fail():
        raise RuntimeError("boom")

    @dramatiq.actor
    def sink(*args):
        pass

    # And an actor that records failures
    failures = []

    @dramatiq.actor
    def record_failure(message_data, error_data):
        failures.append(message_data["actor_name"])

    # When I register a callback on an inner pipeline, then compose it
    # into a larger pipeline that itself has a message appended
    inner = fail.message() | sink.message()
    inner.add_failure_callback(record_failure.message())
    pipe = inner | sink.message()
    pipe.run()

    stub_broker.join(fail.queue_name, fail_fast=False)
    stub_broker.join(record_failure.queue_name, fail_fast=False)
    stub_worker.join()

    # Then the callback should still have run
    assert failures == [fail.actor_name]


def test_pipeline_failure_callback_can_be_an_actor_or_name(stub_broker, stub_worker):
    # Given a pipeline that fails and two actors to use as callbacks
    @dramatiq.actor(max_retries=0)
    def fail():
        raise RuntimeError("boom")

    @dramatiq.actor
    def sink(*args):
        pass

    calls = []

    @dramatiq.actor
    def first_callback(message_data, error_data):
        calls.append("first")

    @dramatiq.actor
    def second_callback(message_data, error_data):
        calls.append("second")

    pipe = fail.message() | sink.message()

    # When I register callbacks using an actor and an actor name
    pipe.add_failure_callback(first_callback)
    pipe.add_failure_callback(second_callback.actor_name)

    # Then both should have been stored as message dicts
    for message in pipe.messages:
        callbacks = message.options["pipe_failure_callbacks"]
        assert [callback["actor_name"] for callback in callbacks] == [
            first_callback.actor_name,
            second_callback.actor_name,
        ]

    # And when the pipeline runs, both callbacks should run
    pipe.run()
    stub_broker.join(fail.queue_name, fail_fast=False)
    stub_broker.join(first_callback.queue_name, fail_fast=False)
    stub_broker.join(second_callback.queue_name, fail_fast=False)
    stub_worker.join()

    assert sorted(calls) == ["first", "second"]


def test_pipeline_failure_callback_rejects_non_messages(stub_broker):
    # Given a pipeline
    @dramatiq.actor
    def do_nothing():
        pass

    pipe = do_nothing.message() | do_nothing.message()

    # When I try to register a plain callable as a failure callback
    # Then a TypeError should be raised
    with pytest.raises(TypeError):
        pipe.add_failure_callback(lambda message_data, error_data: None)


def test_pipeline_failure_callback_preserves_other_callbacks(stub_broker, stub_worker):
    # Given an actor that fails and an independent failure callback
    on_failure_calls, pipeline_calls = [], []

    @dramatiq.actor(max_retries=0, on_failure="on_failure_callback")
    def fail():
        raise RuntimeError("boom")

    @dramatiq.actor
    def on_failure_callback(message_data, error_data):
        on_failure_calls.append(message_data["message_id"])

    # And an actor for the pipeline failure callback
    @dramatiq.actor
    def pipeline_failure_callback(message_data, error_data):
        pipeline_calls.append(message_data["message_id"])

    @dramatiq.actor
    def sink(*args):
        pass

    # When I run a pipeline with a pipeline failure callback
    pipe = fail.message() | sink.message()
    pipe.add_failure_callback(pipeline_failure_callback.message())
    pipe.run()

    stub_broker.join(fail.queue_name, fail_fast=False)
    stub_broker.join(on_failure_callback.queue_name, fail_fast=False)
    stub_broker.join(pipeline_failure_callback.queue_name, fail_fast=False)
    stub_worker.join()

    # Then both the actor's own callback and the pipeline's should run
    assert len(on_failure_calls) == 1
    assert len(pipeline_calls) == 1
    assert on_failure_calls == pipeline_calls


def test_pipeline_failure_callback_runs_after_retry_exhaustion_on_redis(redis_broker, redis_worker):
    # Given a real broker and worker, and an actor that always fails
    attempts = []

    @dramatiq.actor(max_retries=1, min_backoff=100, max_backoff=100)
    def fail():
        attempts.append(1)
        raise RuntimeError("exhausted on redis")

    # And a callback that records failures
    failures = []

    @dramatiq.actor
    def record_failure(message_data, error_data):
        failures.append((message_data, error_data))

    @dramatiq.actor
    def never_run(*args):  # pragma: no cover
        raise AssertionError("should not run")

    # When I run a pipeline with a failure callback
    pipe = fail.message() | never_run.message()
    pipe.add_failure_callback(record_failure.message())
    pipe.run()

    # And wait for the callback to be processed
    assert wait_until(lambda: len(failures) == 1, timeout=30)
    redis_worker.join()

    # Then the actor should have been retried once
    assert len(attempts) == 2

    # And the callback should have run once with the failed message and reason
    assert len(failures) == 1
    message_data, error_data = failures[0]
    assert message_data["actor_name"] == fail.actor_name
    assert error_data == {"type": "RuntimeError", "message": "exhausted on redis"}


def test_pipeline_failure_callback_does_not_run_when_retry_succeeds_on_redis(redis_broker, redis_worker):
    # Given a real broker and worker, and an actor that fails once
    attempts = []

    @dramatiq.actor(max_retries=2, min_backoff=100, max_backoff=100)
    def eventually_succeeds():
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("transient on redis")

    # And a callback that records failures
    failures = []

    @dramatiq.actor
    def record_failure(message_data, error_data):
        failures.append(error_data)

    finish_calls = []

    @dramatiq.actor
    def finish(*args):
        finish_calls.append(1)

    # When I run a pipeline with a failure callback
    pipe = eventually_succeeds.message() | finish.message()
    pipe.add_failure_callback(record_failure.message())
    pipe.run()

    # And wait for the pipeline to complete
    assert wait_until(lambda: len(finish_calls) == 1, timeout=30)
    redis_worker.join()

    # Then the actor should have succeeded on retry
    assert len(attempts) == 2

    # And the failure callback should never have run
    assert failures == []
