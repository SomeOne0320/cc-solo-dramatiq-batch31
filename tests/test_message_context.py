from __future__ import annotations

import threading

import pytest

import dramatiq
from dramatiq import Message, MessageContextError, get_message_context, message_context
from dramatiq.message_context import MESSAGE_CONTEXT_OPTION
from dramatiq.middleware import AsyncIO, MessageContext

from .common import worker


class NotJsonEncodable:
    pass


def test_get_message_context_defaults_to_an_empty_mapping(stub_broker):
    # Given that no message context has been set
    # When I read the context outside of a message
    # Then I get back an empty mapping.
    assert get_message_context() == {}


def test_message_context_is_empty_when_none_was_set(stub_broker, stub_worker):
    # Given that I have an actor that records its context
    seen = []

    @dramatiq.actor
    def accessor():
        seen.append(get_message_context())

    # When I send it a message without any context
    accessor.send()
    stub_broker.join(accessor.queue_name)

    # Then the actor sees an empty mapping.
    assert seen == [{}]


def test_message_context_is_captured_at_send_time(stub_broker, stub_worker):
    # Given an actor that records its context
    seen = []

    @dramatiq.actor
    def accessor():
        seen.append(get_message_context())

    # When I send a message inside a message_context block
    mutable = {"nested": [1, 2]}
    with message_context(run_label="nightly", report_version=42, payload=mutable):
        message = accessor.send()

        # And mutate the original mapping afterwards
        mutable["nested"].append(3)
        mutable["added_later"] = True

    stub_broker.join(accessor.queue_name)

    # Then the sent message kept an independent snapshot.
    assert seen == [{"run_label": "nightly", "report_version": 42, "payload": {"nested": [1, 2]}}]
    assert message.options[MESSAGE_CONTEXT_OPTION] == {
        "run_label": "nightly",
        "report_version": 42,
        "payload": {"nested": [1, 2]},
    }


def test_message_context_does_not_leak_across_threads(stub_broker):
    # Given a thread that sends while a context is active on another thread
    barrier = threading.Barrier(2)
    inside = {}

    @dramatiq.actor
    def accessor():
        pass

    def other_thread():
        with message_context(run_label="other-thread"):
            inside["context"] = get_message_context()
            barrier.wait()

    thread = threading.Thread(target=other_thread)
    thread.start()
    barrier.wait()
    thread.join()

    # Then the main thread never sees the other thread's context.
    assert get_message_context() == {}
    assert inside["context"] == {"run_label": "other-thread"}


def test_nested_message_context_overrides_and_restores(stub_broker):
    # Given nested message_context scopes
    with message_context(run_label="outer", shared="base"):
        outer = get_message_context()
        with message_context(run_label="inner"):
            inner = get_message_context()
        restored = get_message_context()

    # Then the nested scope only overrides the keys it redefines.
    assert outer == {"run_label": "outer", "shared": "base"}
    assert inner == {"run_label": "inner", "shared": "base"}
    # And exiting restores the previous scope.
    assert restored == {"run_label": "outer", "shared": "base"}
    assert get_message_context() == {}


def test_only_explicitly_given_keys_are_attached(stub_broker):
    @dramatiq.actor
    def accessor():
        pass

    with message_context(only="this"):
        message = accessor.message()

    assert set(message.options[MESSAGE_CONTEXT_OPTION]) == {"only"}


def test_non_encodable_values_fail_before_publishing(stub_broker):
    @dramatiq.actor
    def accessor():
        pass

    # Given a value the JSON encoder cannot encode
    # When I open a message_context block with it
    # Then a clear error is raised before any message can be sent.
    with pytest.raises(MessageContextError):
        with message_context(bad=NotJsonEncodable()):
            accessor.send()

    # And nothing was enqueued.
    assert stub_broker.queues[accessor.queue_name].unfinished_tasks == 0


def test_non_encodable_values_fail_before_enqueue_without_actor(stub_broker):
    with pytest.raises(MessageContextError):
        with message_context(bad=NotJsonEncodable()):
            pass  # The error is raised when the block is entered.


def test_non_encodable_values_on_hand_built_messages_fail_before_publish(stub_broker):
    # Given a hand-built message that bypasses Actor.message_with_options
    @dramatiq.actor
    def accessor():
        pass

    message = accessor.message()
    message.options[MESSAGE_CONTEXT_OPTION] = {"bad": NotJsonEncodable()}

    # When the broker tries to publish it
    # Then the explicit context error is raised instead of a raw encoder error.
    with pytest.raises(MessageContextError):
        stub_broker.enqueue(message)

    # And nothing reached the queue.
    assert stub_broker.queues[accessor.queue_name].unfinished_tasks == 0


def test_non_mapping_context_option_is_rejected(stub_broker):
    @dramatiq.actor
    def accessor():
        pass

    message = accessor.message()
    message.options[MESSAGE_CONTEXT_OPTION] = ["not", "a", "mapping"]

    with pytest.raises(MessageContextError):
        stub_broker.enqueue(message)


def test_get_message_context_returns_a_mutable_copy(stub_broker):
    with message_context(key="value"):
        first = get_message_context()
        first["key"] = "tampered"
        second = get_message_context()

    assert second == {"key": "value"}


def test_worker_does_not_leak_context_between_messages(stub_broker, stub_worker):
    # Given an actor that records the context of every message it processes
    seen = []

    @dramatiq.actor
    def accessor(tag):
        seen.append((tag, get_message_context()))

    # When I alternate contexted and plain messages on the same worker
    with message_context(run_label="first"):
        accessor.send("contexted-1")
    accessor.send("plain-1")
    with message_context(run_label="second"):
        accessor.send("contexted-2")
    accessor.send("plain-2")

    stub_broker.join(accessor.queue_name)

    # Then each message sees only its own context.
    assert sorted(seen) == sorted(
        [
            ("contexted-1", {"run_label": "first"}),
            ("plain-1", {}),
            ("contexted-2", {"run_label": "second"}),
            ("plain-2", {}),
        ]
    )


def test_independent_messages_to_the_same_actor_keep_their_own_context(stub_broker, stub_worker):
    seen = []

    @dramatiq.actor
    def accessor(tag):
        seen.append((tag, get_message_context()))

    with message_context(run_label="a"):
        accessor.send("a")
    with message_context(run_label="b"):
        accessor.send("b")

    stub_broker.join(accessor.queue_name)

    assert sorted(seen) == [("a", {"run_label": "a"}), ("b", {"run_label": "b"})]


def test_context_is_encoded_on_the_wire(stub_broker):
    @dramatiq.actor
    def accessor():
        pass

    with message_context(run_label="wire"):
        message = accessor.message()

    encoded = message.encode()
    assert b"dramatiq_message_context" in encoded

    decoded = Message.decode(encoded)
    assert decoded.options[MESSAGE_CONTEXT_OPTION] == {"run_label": "wire"}


def test_messages_without_context_have_no_context_option(stub_broker):
    @dramatiq.actor
    def accessor():
        pass

    message = accessor.message()
    assert MESSAGE_CONTEXT_OPTION not in message.options
    assert MESSAGE_CONTEXT_OPTION.encode() not in message.encode()


def test_pipeline_inherits_message_context(stub_broker, stub_worker):
    seen = []

    @dramatiq.actor
    def first(x):
        seen.append(("first", x, get_message_context()))
        return x + 1

    @dramatiq.actor
    def second(x):
        seen.append(("second", x, get_message_context()))

    # Given a pipeline built and run inside a message_context block
    with message_context(run_label="pipeline", report_version=7):
        dramatiq.pipeline([first.message(1), second.message()]).run()

    stub_broker.join("default")

    # Then both stages read the same context.
    assert ("first", 1, {"run_label": "pipeline", "report_version": 7}) in seen
    assert ("second", 2, {"run_label": "pipeline", "report_version": 7}) in seen


def test_pipeline_downstream_inherits_context_from_processing_message(stub_broker, stub_worker):
    # Given messages composed without going through Actor.message_with_options
    seen = []

    @dramatiq.actor
    def first(x):
        seen.append(("first", get_message_context()))
        return x

    @dramatiq.actor
    def second(x):
        seen.append(("second", get_message_context()))

    with message_context(run_label="hand-off"):
        first_message = first.message(1)
        second_message = Message(**second.message().asdict())
        dramatiq.pipeline([first_message, second_message]).run()

    stub_broker.join("default")

    # Then the downstream message still inherits the upstream context.
    assert ("first", {"run_label": "hand-off"}) in seen
    assert ("second", {"run_label": "hand-off"}) in seen


def test_retries_inherit_message_context(stub_broker, stub_worker):
    attempts = []

    @dramatiq.actor(max_retries=1, min_backoff=1, max_backoff=1)
    def flaky():
        attempts.append(get_message_context())
        if len(attempts) == 1:
            raise RuntimeError("boom")

    with message_context(run_label="retrying"):
        flaky.send()

    stub_broker.join(flaky.queue_name)

    assert attempts == [
        {"run_label": "retrying"},
        {"run_label": "retrying"},
    ]


def test_messages_dispatched_from_an_actor_inherit_context(stub_broker, stub_worker):
    seen = []

    @dramatiq.actor
    def child(tag):
        seen.append((tag, get_message_context()))

    @dramatiq.actor
    def parent():
        seen.append(("parent", get_message_context()))
        # An explicitly dispatched message inherits the current context.
        child.send("inherited")
        # And nested scopes can override individual keys for the new message only.
        with message_context(run_label="adhoc"):
            child.send("overridden")

    with message_context(run_label="in-actor", report_version=1):
        parent.send()

    stub_broker.join("default")

    assert ("parent", {"run_label": "in-actor", "report_version": 1}) in seen
    assert ("inherited", {"run_label": "in-actor", "report_version": 1}) in seen
    assert ("overridden", {"run_label": "adhoc", "report_version": 1}) in seen


def test_async_actors_can_read_message_context(stub_broker):
    stub_broker.add_middleware(AsyncIO())

    seen = []

    @dramatiq.actor
    async def async_accessor(tag):
        seen.append((tag, get_message_context()))

    with worker(stub_broker, worker_timeout=50, worker_threads=1) as stub_worker:
        with message_context(run_label="async"):
            async_accessor.send("contexted")
        async_accessor.send("plain")

        stub_broker.join(async_accessor.queue_name)
        stub_worker.join()

    assert sorted(seen) == [
        ("contexted", {"run_label": "async"}),
        ("plain", {}),
    ]


def test_context_does_not_leak_between_messages_on_a_reused_worker_thread(stub_broker):
    # Given a single worker thread that processes many messages in turn
    seen = []

    @dramatiq.actor(max_retries=0)
    def accessor(tag, fail=False):
        seen.append((tag, get_message_context()))
        if fail:
            raise RuntimeError("boom")

    with worker(stub_broker, worker_timeout=20, worker_threads=1):
        for index in range(10):
            if index % 2:
                with message_context(run_label=f"run-{index}"):
                    accessor.send(index, fail=(index == 5))
            else:
                accessor.send(index)

        stub_broker.join(accessor.queue_name, fail_fast=False)

    # Then failures and successes alike leave nothing behind for the
    # next message processed on the same thread.
    for index in range(10):
        expected = {"run_label": f"run-{index}"} if index % 2 else {}
        assert (index, expected) in seen


def test_concurrent_async_actors_keep_their_own_context(stub_broker):
    # Given async actors that yield control to the shared event loop
    stub_broker.add_middleware(AsyncIO())
    import asyncio

    seen = []

    @dramatiq.actor
    async def async_accessor(tag):
        # Yield repeatedly so the two coroutines genuinely interleave on
        # the single event-loop thread.
        for _ in range(5):
            await asyncio.sleep(0.01)
        seen.append((tag, get_message_context()))

    with worker(stub_broker, worker_timeout=50, worker_threads=2):
        with message_context(run_label="a"):
            async_accessor.send("a")
        with message_context(run_label="b"):
            async_accessor.send("b")

        stub_broker.join(async_accessor.queue_name)

    assert sorted(seen) == [("a", {"run_label": "a"}), ("b", {"run_label": "b"})]


def test_context_survives_a_custom_encoder(stub_broker, stub_worker):
    # Given the pickle encoder is in use
    dramatiq.set_encoder(dramatiq.PickleEncoder())
    try:
        seen = []

        @dramatiq.actor
        def accessor():
            seen.append(get_message_context())

        with message_context(run_label="pickled", values={1, 2, 3}):
            accessor.send()

        stub_broker.join(accessor.queue_name)

        assert seen == [{"run_label": "pickled", "values": {1, 2, 3}}]
    finally:
        dramatiq.set_encoder(dramatiq.JSONEncoder())


def test_non_encodable_values_raise_a_clear_error_with_any_encoder(stub_broker):
    # The pickle encoder fails with PicklingError rather than TypeError;
    # it must still surface as the explicit context error.
    dramatiq.set_encoder(dramatiq.PickleEncoder())
    try:
        with pytest.raises(MessageContextError):
            with message_context(fn=lambda: 1):
                pass
    finally:
        dramatiq.set_encoder(dramatiq.JSONEncoder())


def test_message_context_middleware_resets_context_after_a_failure(stub_broker):
    # Given the MessageContext middleware on a fresh broker
    middleware = next(m for m in stub_broker.middleware if isinstance(m, MessageContext))

    class Proxy:
        options = {MESSAGE_CONTEXT_OPTION: {"run_label": "failed"}}

    proxy = Proxy()

    # When a message fails while being processed
    middleware.before_process_message(stub_broker, proxy)
    assert get_message_context() == {"run_label": "failed"}
    middleware.after_process_message(stub_broker, proxy, exception=RuntimeError("boom"))

    # Then its context is removed from the worker thread afterwards.
    assert get_message_context() == {}
    assert not hasattr(proxy, "_message_context_token")


def test_message_context_middleware_resets_context_after_a_skip(stub_broker):
    middleware = next(m for m in stub_broker.middleware if isinstance(m, MessageContext))

    class Proxy:
        options = {MESSAGE_CONTEXT_OPTION: {"run_label": "skipped"}}

    proxy = Proxy()
    middleware.before_process_message(stub_broker, proxy)
    middleware.after_skip_message(stub_broker, proxy)

    assert get_message_context() == {}
    assert not hasattr(proxy, "_message_context_token")


def test_message_context_middleware_ignores_malformed_context(stub_broker):
    middleware = next(m for m in stub_broker.middleware if isinstance(m, MessageContext))

    class Proxy:
        options = {MESSAGE_CONTEXT_OPTION: ["not", "a", "mapping"]}

    proxy = Proxy()
    middleware.before_process_message(stub_broker, proxy)
    try:
        # A malformed context from a foreign producer degrades to empty
        # rather than breaking message processing.
        assert get_message_context() == {}
    finally:
        middleware.after_process_message(stub_broker, proxy)

    assert get_message_context() == {}
