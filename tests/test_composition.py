from __future__ import annotations

import time
from threading import Condition, Event

import pytest

import dramatiq
from dramatiq import InvalidPipeResultKwargs, group, middleware, pipeline
from dramatiq.middleware import GroupCallbacks
from dramatiq.results import ResultFailure, Results, ResultTimeout
from dramatiq.results.backends import StubBackend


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


def test_pipe_result_kwargs_maps_result_fields_onto_keyword_arguments(stub_broker, stub_worker):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))

    @dramatiq.actor(store_results=True)
    def make_quote():
        return {"price": 100, "currency": "USD", "extra": "ignored"}

    seen = {}

    @dramatiq.actor(store_results=True)
    def settle(*, price, currency, tag):
        seen["args"] = ()
        seen["kwargs"] = {"price": price, "currency": currency, "tag": tag}
        return seen["kwargs"]

    # When I pipe a quote into a message that maps two result fields onto
    # keyword arguments while keeping its own pre-existing keyword argument
    pipe = pipeline(
        [
            make_quote.message(),
            settle.message_with_options(
                kwargs={"tag": "vip"},
                pipe_result_kwargs={"price": "price", "currency": "currency"},
            ),
        ]
    )
    pipe.run()
    stub_broker.join(settle.queue_name)
    stub_worker.join()

    # Then only the mapped keywords are passed; the whole result is not
    # appended as a positional argument and the message's own kwargs survive
    assert seen == {"args": (), "kwargs": {"price": 100, "currency": "USD", "tag": "vip"}}
    assert pipe.messages[1].options["pipe_result_kwargs"] == {"price": "price", "currency": "currency"}


def test_pipe_result_kwargs_supports_renaming_fields(stub_broker, stub_worker):
    # Given a result backend and results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))

    @dramatiq.actor(store_results=True)
    def make_quote():
        return {"gross": 100}

    seen = {}

    @dramatiq.actor(store_results=True)
    def settle(*, amount):
        seen["amount"] = amount
        return amount

    # When the target keyword name differs from the source field name
    pipe = pipeline(
        [
            make_quote.message(),
            settle.message_with_options(pipe_result_kwargs={"amount": "gross"}),
        ]
    )
    pipe.run()
    stub_broker.join(settle.queue_name)
    stub_worker.join()

    # Then the source field is handed off under the target keyword name
    assert seen == {"amount": 100}


def test_pipe_result_kwargs_does_not_append_the_whole_result(stub_broker, stub_worker):
    # Given a result backend and results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))

    @dramatiq.actor(store_results=True)
    def make_quote():
        return {"price": 100, "currency": "USD"}

    seen = {}

    @dramatiq.actor(store_results=True)
    def settle(*args, price, currency):
        seen["args"] = args
        seen["kwargs"] = {"price": price, "currency": currency}

    # When a mapped pipeline step runs
    pipe = pipeline(
        [
            make_quote.message(),
            settle.message_with_options(pipe_result_kwargs={"price": "price", "currency": "currency"}),
        ]
    )
    pipe.run()
    stub_broker.join(settle.queue_name)
    stub_worker.join()

    # Then no positional result is appended and unmapped fields are dropped
    assert seen == {"args": (), "kwargs": {"price": 100, "currency": "USD"}}


def test_pipelines_without_pipe_result_kwargs_keep_positional_handoff(stub_broker, stub_worker):
    # Given a result backend and results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))

    @dramatiq.actor(store_results=True)
    def make_quote():
        return {"price": 100}

    seen = {}

    @dramatiq.actor(store_results=True)
    def sink(*args, **kwargs):
        seen["args"] = args
        seen["kwargs"] = kwargs
        return None

    # When a plain pipeline without any mapping runs
    pipe = pipeline([make_quote.message(), sink.message()])
    pipe.run()
    stub_broker.join(sink.queue_name)
    stub_worker.join()

    # Then the previous result is still appended as a positional argument
    assert seen == {"args": ({"price": 100},), "kwargs": {}}


def test_pipe_result_kwargs_failure_when_result_is_not_a_mapping(stub_broker, stub_worker):
    # Given a result backend and results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))

    @dramatiq.actor(store_results=True)
    def returns_scalar():
        return 42

    downstream_ran = False

    @dramatiq.actor(store_results=True)
    def settle(*, price):
        nonlocal downstream_ran
        downstream_ran = True
        return price

    # When the upstream result is not a mapping but a mapping is configured
    pipe = pipeline(
        [
            returns_scalar.message(),
            settle.message_with_options(pipe_result_kwargs={"price": "price"}),
        ]
    )
    pipe.run()
    stub_broker.join(settle.queue_name, fail_fast=False)
    stub_worker.join()

    # Then the downstream actor never runs
    assert not downstream_ran

    # And the handoff error is observable through the pipeline's result
    with pytest.raises(ResultFailure) as exc_info:
        pipe.get_result(block=True, timeout=5000)
    assert exc_info.value.orig_exc_type == "PipeResultHandoffError"


def test_pipe_result_kwargs_failure_when_a_required_field_is_missing(stub_broker, stub_worker):
    # Given a result backend and results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))

    @dramatiq.actor(store_results=True)
    def make_quote():
        return {"price": 100}

    downstream_ran = False

    @dramatiq.actor(store_results=True)
    def settle(*, price, currency):
        nonlocal downstream_ran
        downstream_ran = True
        return price, currency

    # When the result is missing one of the mapped source fields
    pipe = pipeline(
        [
            make_quote.message(),
            settle.message_with_options(pipe_result_kwargs={"price": "price", "currency": "currency"}),
        ]
    )
    pipe.run()
    stub_broker.join(settle.queue_name, fail_fast=False)
    stub_worker.join()

    # Then the downstream actor never runs
    assert not downstream_ran

    # And the handoff error names the missing field
    with pytest.raises(ResultFailure) as exc_info:
        pipe.get_result(block=True, timeout=5000)
    assert exc_info.value.orig_exc_type == "PipeResultHandoffError"
    assert "currency" in exc_info.value.orig_exc_msg


def test_pipe_result_kwargs_accepts_any_mapping_result(stub_broker, stub_worker):
    # Given a result backend and results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))

    @dramatiq.actor(store_results=True)
    def make_quote():
        from collections import OrderedDict

        return OrderedDict([("price", 100)])

    seen = {}

    @dramatiq.actor(store_results=True)
    def settle(*, price):
        seen["price"] = price
        return price

    # When the upstream result is a mapping that is not a plain dict
    pipe = pipeline([make_quote.message(), settle.message_with_options(pipe_result_kwargs={"price": "price"})])
    pipe.run()
    stub_broker.join(settle.queue_name)
    stub_worker.join()

    # Then the field is still mapped onto the keyword argument
    assert seen == {"price": 100}


def test_pipe_result_kwargs_failure_without_store_results_does_not_block_pipeline(stub_broker, stub_worker):
    # Given a broker WITHOUT any results middleware
    downstream_ran = False

    @dramatiq.actor
    def returns_scalar():
        return 42

    @dramatiq.actor
    def settle(*, price):
        nonlocal downstream_ran
        downstream_ran = True
        return price

    # When the handoff fails but nothing stores results
    pipe = pipeline(
        [
            returns_scalar.message(),
            settle.message_with_options(pipe_result_kwargs={"price": "price"}),
        ]
    )
    pipe.run()
    stub_broker.join(returns_scalar.queue_name)
    stub_worker.join()

    # Then the downstream actor still never runs and the queue drains cleanly
    assert not downstream_ran
    assert stub_broker.dead_letters == []


def test_pipe_result_kwargs_uses_the_final_value_after_retries(stub_broker, stub_worker):
    # Given a result backend and results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))

    attempts = []
    seen = {}

    # And an actor that fails once before returning its result
    @dramatiq.actor(store_results=True, max_retries=2, min_backoff=100, max_backoff=100)
    def flaky_quote():
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("transient failure")
        return {"price": 250}

    @dramatiq.actor(store_results=True, max_retries=0)
    def settle(*, price):
        seen["price"] = price
        return price

    # When the pipeline's first step retries and then succeeds
    pipe = pipeline(
        [
            flaky_quote.message(),
            settle.message_with_options(pipe_result_kwargs={"price": "price"}),
        ]
    )
    pipe.run()
    stub_broker.join(settle.queue_name)
    stub_worker.join()

    # Then the mapping is applied only to the final successful value
    assert len(attempts) == 2
    assert seen == {"price": 250}
    assert pipe.get_result(block=True, timeout=5000) == 250


def test_pipe_result_kwargs_is_retained_when_pipelines_are_composed(stub_broker, stub_worker):
    # Given a result backend and results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))

    @dramatiq.actor(store_results=True)
    def make_quote():
        return {"price": 100}

    @dramatiq.actor(store_results=True)
    def passthrough(result):
        return result

    seen = {}

    @dramatiq.actor(store_results=True)
    def sink(*, price):
        seen["price"] = price
        return price

    # When a pipeline containing a mapping is flattened into another pipeline.
    # The inner pipeline forwards the outer result, then maps it onto keywords.
    inner = pipeline(
        [
            passthrough.message(),
            sink.message_with_options(pipe_result_kwargs={"price": "price"}),
        ]
    )
    outer = pipeline([make_quote.message(), inner])

    # Then the mapping survives the flattening and is referenced by the
    # preceding message's pipe target
    assert len(outer.messages) == 3
    assert outer.messages[2].options["pipe_result_kwargs"] == {"price": "price"}
    assert outer.messages[1].options["pipe_target"]["options"]["pipe_result_kwargs"] == {"price": "price"}

    outer.run()
    stub_broker.join(sink.queue_name)
    stub_worker.join()

    assert seen == {"price": 100}


def test_pipe_result_kwargs_is_retained_through_pipe_operator(stub_broker):
    # Given two actors
    @dramatiq.actor
    def first():
        return {"price": 100}

    @dramatiq.actor
    def second(*, price):
        return price

    # When a pipeline is built with the pipe operator
    pipe = first.message() | second.message_with_options(pipe_result_kwargs={"price": "price"})

    # Then the mapping is preserved
    assert pipe.messages[1].options["pipe_result_kwargs"] == {"price": "price"}
    assert pipe.messages[0].options["pipe_target"]["options"]["pipe_result_kwargs"] == {"price": "price"}


def test_pipe_result_kwargs_rejected_on_first_pipeline_message(stub_broker):
    @dramatiq.actor
    def first(*, price):
        return price

    # When the mapping is placed on the very first message of a pipeline
    # Then building the pipeline raises before it can ever be run
    with pytest.raises(InvalidPipeResultKwargs, match="first message"):
        pipeline([first.message_with_options(pipe_result_kwargs={"price": "price"})])


def test_pipe_result_kwargs_rejected_when_overlapping_existing_kwargs(stub_broker):
    @dramatiq.actor
    def first():
        return {"price": 100}

    @dramatiq.actor
    def second(*, price):
        return price

    # When a mapped target keyword is already passed explicitly on the message
    # Then building the pipeline raises naming the conflicting keyword
    with pytest.raises(InvalidPipeResultKwargs, match="price"):
        pipeline(
            [
                first.message(),
                second.message_with_options(kwargs={"price": 1}, pipe_result_kwargs={"price": "price"}),
            ]
        )


def test_pipe_result_kwargs_rejected_together_with_pipe_ignore(stub_broker):
    @dramatiq.actor
    def first():
        return {"price": 100}

    @dramatiq.actor
    def second():
        return None

    # When a message both ignores and maps the previous result
    # Then building the pipeline raises
    with pytest.raises(InvalidPipeResultKwargs, match="pipe_ignore"):
        pipeline(
            [
                first.message(),
                second.message_with_options(pipe_ignore=True, pipe_result_kwargs={"price": "price"}),
            ]
        )


def test_pipe_result_kwargs_rejected_when_not_a_non_empty_mapping(stub_broker):
    @dramatiq.actor
    def first():
        return None

    @dramatiq.actor
    def second():
        return None

    # When the configured value is not a non-empty mapping
    # Then building the pipeline raises
    with pytest.raises(InvalidPipeResultKwargs):
        pipeline([first.message(), second.message_with_options(pipe_result_kwargs={})])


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
