from __future__ import annotations

import time
from unittest.mock import patch

import pytest

import dramatiq
from dramatiq.message import Message
from dramatiq.middleware import Middleware, SkipMessage
from dramatiq.results import (
    ATTEMPT_STATUS_FAILURE,
    ATTEMPT_STATUS_SUCCESS,
    ResultBackend,
    ResultFailure,
    ResultMissing,
    Results,
    ResultTimeout,
)
from dramatiq.results.backends import StubBackend


def test_actors_can_store_results(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that stores results
    @dramatiq.actor(store_results=True)
    def do_work():
        return 42

    # When I send that actor a message
    message = do_work.send()

    # And wait for a result
    result = result_backend.get_result(message, block=True)

    # Then the result should be what the actor returned
    assert result == 42


def test_actors_results_are_backwards_compatible(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that stores results
    @dramatiq.actor(store_results=True)
    def do_work():
        return 42

    # And I have a result created using an old version of dramatiq
    message = do_work.message()
    message_key = result_backend.build_message_key(message)
    result_backend._store(message_key, 42, 3600000)

    # When I grab that result
    result = result_backend.get_result(message, block=True)

    # Then it should be unwrapped correctly
    assert result == 42


def test_use_namespace_prefix_keys_produces_readable_key(stub_broker, stub_worker):
    # Given a result backend with use_namespace_prefix_keys enabled
    backend = StubBackend(namespace="myns", use_namespace_prefix_keys=True)
    stub_broker.add_middleware(Results(backend=backend))

    # And an actor that stores results
    @dramatiq.actor(store_results=True)
    def do_work():
        return 99

    # When I send that actor a message and wait for the result
    message = do_work.send()
    result = backend.get_result(message, block=True)

    # Then the result should be correct
    assert result == 99

    # And the stored key should start with the namespace prefix (not be an opaque hash)
    message_key = backend.build_message_key(message)
    assert message_key.startswith("myns:")

    # And then continue with the queue name
    assert message_key.startswith("myns:default:")

    # And then the actor name
    assert message_key.startswith("myns:default:do_work:")

    # And finally end with the message ID
    message_id = message.message_id
    assert message_key.endswith(f":{message_id}")


def test_use_namespace_prefix_keys_default_is_legacy_hash(stub_broker):
    # Given a result backend with the default (legacy) behaviour
    backend = StubBackend(namespace="myns")

    # And a message
    message = Message(
        queue_name="default",
        actor_name="do_work",
        args=(),
        kwargs={},
        options={},
    )

    # Then the key should be a 32-character hex MD5 digest, not a prefixed string
    key = backend.build_message_key(message)
    assert len(key) == 32
    assert key.isalnum()
    assert not key.startswith("myns:")


def test_actors_can_store_exceptions(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that stores results
    @dramatiq.actor(store_results=True, max_retries=0)
    def do_work():
        raise RuntimeError("failed")

    # When I send that actor a message
    message = do_work.send()

    # And wait for a result
    # Then the result should be an exception
    with pytest.raises(ResultFailure) as e:
        result_backend.get_result(message, block=True)

    assert str(e.value) == "actor raised RuntimeError: failed"
    assert e.value.orig_exc_type == "RuntimeError"
    assert e.value.orig_exc_msg == "failed"


def test_retrieving_a_result_can_raise_result_missing(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that sleeps for a long time before it stores a result
    @dramatiq.actor(store_results=True)
    def do_work():
        time.sleep(0.2)
        return 42

    # When I send that actor a message
    message = do_work.send()

    # And get the result without blocking
    # Then a ResultMissing error should be raised
    with pytest.raises(ResultMissing):
        result_backend.get_result(message)


def test_retrieving_a_result_can_time_out(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that sleeps for a long time before it stores a result
    @dramatiq.actor(store_results=True)
    def do_work():
        time.sleep(0.2)
        return 42

    # When I send that actor a message
    message = do_work.send()

    # And wait for a result
    # Then a ResultTimeout error should be raised
    with pytest.raises(ResultTimeout):
        result_backend.get_result(message, block=True, timeout=100)


def test_messages_can_get_results_from_backend(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that stores a result
    @dramatiq.actor(store_results=True)
    def do_work():
        return 42

    # When I send that actor a message
    message = do_work.send()

    # And wait for a result
    # Then I should get that result back
    assert message.get_result(backend=result_backend, block=True) == 42


def test_messages_can_get_results_from_inferred_backend(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that stores a result
    @dramatiq.actor(store_results=True)
    def do_work():
        return 42

    # When I send that actor a message
    message = do_work.send()

    # And wait for a result
    # Then I should get that result back
    assert message.get_result(block=True) == 42


def test_messages_without_actor_not_crashing_lookup_options(stub_broker, redis_result_backend):
    message = Message(
        queue_name="default",
        actor_name="idontexist",
        args=(),
        kwargs={},
        options={},
    )
    assert Results(backend=redis_result_backend).after_nack(stub_broker, message) is None


def test_messages_can_fail_to_get_results_if_there_is_no_backend(stub_broker, stub_worker):
    # Given an actor that doesn't store results
    @dramatiq.actor
    def do_work():
        return 42

    # When I send that actor a message
    message = do_work.send()

    # And wait for a result
    # Then I should get a RuntimeError back
    with pytest.raises(RuntimeError):
        message.get_result()


def test_actor_no_warning_when_returns_none(stub_broker, stub_worker):
    # Given that I've mocked the logging class
    with patch("logging.Logger.warning") as warning_mock:
        # And I have an actor that always returns None, and does not store results
        @dramatiq.actor
        def nothing():
            pass

        # When I send that actor a message
        nothing.send()

        # And wait for the message to get processed
        stub_broker.join(nothing.queue_name)
        stub_worker.join()

        # Then a warning should not be logged
        warning_messages = [args[0] for _, args, _ in warning_mock.mock_calls]
        assert not any("Consider adding the Results middleware" in x for x in warning_messages)


def test_actor_warning_when_returns_result_and_no_results_middleware_present(stub_broker, stub_worker):
    # Given that I've mocked the logging class
    with patch("logging.Logger.warning") as warning_mock:
        # And I have an actor that always returns 1, and does not store results
        @dramatiq.actor
        def always_1():
            return 1

        # When I send that actor a message
        always_1.send()

        # And wait for the message to get processed
        stub_broker.join(always_1.queue_name)
        stub_worker.join()

        # Then a warning should be logged
        warning_messages = [args[0] for _, args, _ in warning_mock.mock_calls]
        assert any("Consider adding the Results middleware" in x for x in warning_messages)


def test_actor_warning_when_returns_result_and_store_results_is_not_set(stub_broker, stub_worker):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))
    # And that I've mocked the logging class
    with patch("logging.Logger.warning") as warning_mock:
        # And I have an actor that always returns 1, and does not store results
        @dramatiq.actor
        def always_1():
            return 1

        # When I send that actor a message
        always_1.send()

        # And wait for the message to get processed
        stub_broker.join(always_1.queue_name)
        stub_worker.join()

        # Then a warning should be logged
        warning_messages = [args[0] for _, args, _ in warning_mock.mock_calls]
        assert any("the value has been discarded" in x for x in warning_messages)


def test_actor_no_warning_when_returns_result_while_piping_and_store_results_is_not_set(stub_broker, stub_worker):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=StubBackend()))
    # And that I've mocked the logging class
    with patch("logging.Logger.warning") as warning_mock:
        # And I have an actor that always returns 1, and does not store results
        @dramatiq.actor
        def always_1():
            return 1

        # And an actor that takes a single argument
        @dramatiq.actor
        def noop(x):
            pass

        # When I send that actor a message
        (always_1.message() | noop.message()).run()

        # And wait for the message to get processed
        stub_broker.join(always_1.queue_name)
        stub_worker.join()

        # Then a warning should not be logged
        warning_messages = [args[0] for _, args, _ in warning_mock.mock_calls]
        assert not any("the value has been discarded" in x for x in warning_messages)


def test_actor_no_warning_when_returns_result_while_piping(stub_broker, stub_worker):
    # Given that I've mocked the logging class
    with patch("logging.Logger.warning") as warning_mock:
        # And I have an actor that always returns 1, and does not store results
        @dramatiq.actor
        def always_1():
            return 1

        # And an actor that takes a single argument
        @dramatiq.actor
        def noop(x):
            pass

        # When I send that actor a message
        (always_1.message() | noop.message()).run()

        # And wait for the message to get processed
        stub_broker.join(noop.queue_name)
        stub_worker.join()

        # Then a warning should not be logged
        warning_messages = [args[0] for _, args, _ in warning_mock.mock_calls]
        assert not any("Consider adding the Results middleware" in x for x in warning_messages)


def test_actor_no_warning_when_returns_result_and_results_middleware_present(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))
    # And that I've mocked the logging class
    with patch("logging.Logger.warning") as warning_mock:
        # And I have an actor that always returns 1, and does store results
        @dramatiq.actor(store_results=True)
        def always_1():
            return 1

        # When I send that actor a message
        always_1.send()

        # And wait for the message to get processed
        stub_broker.join(always_1.queue_name)
        stub_worker.join()

        # Then a warning should not be logged
        warning_messages = [args[0] for _, args, _ in warning_mock.mock_calls]
        assert not any("Consider adding the Results middleware" in x for x in warning_messages)


def test_age_limit_skipped_messages_store_consistent_exceptions(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results and age limit (by default) middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And an actor that stores a result but has a strict age limit
    @dramatiq.actor(store_results=True, max_age=1)
    def do_work():
        return 42

    # When I send that actor a message that exceeds the age limit
    message = do_work.send_with_options(args=[], kwargs={}, delay=2)

    # And wait for a result
    # Then the result should be an exception
    with pytest.raises(ResultFailure) as exc_1:
        result_backend.get_result(message, block=True)

    assert str(exc_1.value) == "actor raised SkipMessage: Message age limit exceeded"
    assert exc_1.value.orig_exc_type == "SkipMessage"
    assert exc_1.value.orig_exc_msg == "Message age limit exceeded"

    # If I sleep and get the result again
    time.sleep(0.2)

    # Then the result should still be the same exception
    with pytest.raises(ResultFailure) as exc_2:
        result_backend.get_result(message)
    assert str(exc_2.value) == str(exc_1.value)
    assert exc_2.value.orig_exc_type == exc_1.value.orig_exc_type
    assert exc_2.value.orig_exc_msg == exc_1.value.orig_exc_msg


def test_custom_skipped_messages_with_no_fail_stores_none(stub_broker, stub_worker, result_backend):
    # Given a result backend
    # And a broker with the results middleware
    stub_broker.add_middleware(Results(backend=result_backend))

    # And a custom middleware that skips messages but does not fail messages
    class SkipMiddleware(Middleware):
        def before_process_message(self, broker, message):
            raise SkipMessage("Custom skip")

    stub_broker.add_middleware(SkipMiddleware())

    # And an actor that stores a result
    @dramatiq.actor(store_results=True)
    def do_work():
        return 42

    # When I send that actor a message that will be skipped
    sent_message = do_work.send()

    # And wait for a result
    # Then the result should be None.
    assert result_backend.get_result(sent_message, block=True) is None

    # If I sleep and get the result again
    time.sleep(0.2)

    # Then the result should still be None.
    assert result_backend.get_result(sent_message) is None


@pytest.fixture
def attempt_backends(redis_result_backend):
    # memcached doesn't support attempts, so only the stub and redis
    # backends are exercised here.
    return {"stub": StubBackend(), "redis": redis_result_backend}


@pytest.fixture(params=["stub", "redis"])
def attempt_backend(request, attempt_backends):
    return attempt_backends[request.param]


def test_attempts_record_failure_then_success_in_retry_order(stub_broker, stub_worker, attempt_backend):
    # Given a backend that stores attempts
    # And a broker with the results middleware and attempts enabled
    stub_broker.add_middleware(Results(backend=attempt_backend, store_attempts=True))

    # And an actor that fails the first time and succeeds on retry
    attempts = []

    @dramatiq.actor(store_results=True, max_retries=1, min_backoff=100, max_backoff=500)
    def do_work():
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("first attempt failed")
        return 42

    # When I send that actor a message and wait for processing
    message = do_work.send()
    stub_broker.join(do_work.queue_name, fail_fast=False)
    stub_worker.join()

    # Then the terminal result is still the success value at its usual location
    assert message.get_result(backend=attempt_backend, block=True) == 42

    # And the attempts read back are ordered by number with the failure first
    records = message.get_attempts(backend=attempt_backend)
    assert [record["number"] for record in records] == [1, 2]
    assert records[0] == {
        "number": 1,
        "status": ATTEMPT_STATUS_FAILURE,
        "exn": {"type": "RuntimeError", "msg": "first attempt failed"},
    }
    assert records[1] == {"number": 2, "status": ATTEMPT_STATUS_SUCCESS, "exn": None}


def test_attempts_record_repeated_failures_until_retries_run_out(stub_broker, stub_worker, attempt_backend):
    # Given a backend that stores attempts
    stub_broker.add_middleware(Results(backend=attempt_backend, store_attempts=True))

    # And an actor that always fails
    @dramatiq.actor(store_results=True, max_retries=2, min_backoff=100, max_backoff=500)
    def do_work():
        raise RuntimeError("always failing")

    # When I send that actor a message and wait for processing
    message = do_work.send()
    stub_broker.join(do_work.queue_name, fail_fast=False)
    stub_worker.join()

    # Then get_result still raises the terminal failure, as before
    with pytest.raises(ResultFailure) as exc_info:
        message.get_result(backend=attempt_backend, block=True)
    assert exc_info.value.orig_exc_type == "RuntimeError"

    # And every attempt was recorded in order
    records = message.get_attempts(backend=attempt_backend)
    assert [record["number"] for record in records] == [1, 2, 3]
    assert all(record["status"] == ATTEMPT_STATUS_FAILURE for record in records)
    assert all(record["exn"] == {"type": "RuntimeError", "msg": "always failing"} for record in records)


def test_attempts_are_not_recorded_when_disabled(stub_broker, stub_worker, attempt_backend):
    # Given a broker with the results middleware but attempts disabled
    stub_broker.add_middleware(Results(backend=attempt_backend, store_results=True))

    @dramatiq.actor(max_retries=1, min_backoff=100, max_backoff=500)
    def do_work():
        return 42

    # When I send that actor a message and wait for processing
    message = do_work.send()
    stub_broker.join(do_work.queue_name, fail_fast=False)
    stub_worker.join()

    # Then the result is available as usual
    assert message.get_result(backend=attempt_backend, block=True) == 42

    # But no attempts were recorded
    with pytest.raises(ResultMissing):
        message.get_attempts(backend=attempt_backend)


def test_first_failure_does_not_change_get_result_semantics(stub_broker, stub_worker, attempt_backend):
    # Given attempts are enabled without storing terminal results
    stub_broker.add_middleware(Results(backend=attempt_backend, store_attempts=True))

    @dramatiq.actor(store_results=False, max_retries=0, min_backoff=100, max_backoff=500)
    def do_work():
        raise RuntimeError("boom")

    # When the single attempt fails
    message = do_work.send()
    stub_broker.join(do_work.queue_name, fail_fast=False)
    stub_worker.join()

    # Then get_result still reports the result as missing, rather than
    # surfacing the failure just because attempt recording is on
    with pytest.raises(ResultMissing):
        message.get_result(backend=attempt_backend)

    # While the failure attempt itself is fully recorded
    records = message.get_attempts(backend=attempt_backend)
    assert len(records) == 1
    assert records[0]["status"] == ATTEMPT_STATUS_FAILURE
    assert records[0]["exn"] == {"type": "RuntimeError", "msg": "boom"}


def test_writing_the_same_attempt_twice_keeps_a_single_record(attempt_backend):
    # Given a message
    message = Message(
        queue_name="default",
        actor_name="do_work",
        args=(),
        kwargs={},
        options={"retries": 0},
    )

    # When the same attempt (same retries counter) is stored twice
    attempt_backend.store_attempt(message, ATTEMPT_STATUS_FAILURE, ttl=60000, exception=RuntimeError("boom"))
    attempt_backend.store_attempt(message, ATTEMPT_STATUS_FAILURE, ttl=60000, exception=RuntimeError("boom"))

    # Then only one record exists
    records = attempt_backend.get_attempts(message)
    assert len(records) == 1
    assert records[0]["number"] == 1

    # And a later retry is recorded as a separate attempt
    message.options["retries"] = 1
    attempt_backend.store_attempt(message, ATTEMPT_STATUS_SUCCESS, ttl=60000)
    records = attempt_backend.get_attempts(message)
    assert [record["number"] for record in records] == [1, 2]
    assert records[1]["status"] == ATTEMPT_STATUS_SUCCESS


def test_attempt_records_are_copies_and_cannot_pollute_later_reads(attempt_backend):
    # Given a message with a recorded failure and a success
    message = Message(
        queue_name="default",
        actor_name="do_work",
        args=(),
        kwargs={},
        options={"retries": 0},
    )
    attempt_backend.store_attempt(message, ATTEMPT_STATUS_FAILURE, ttl=60000, exception=RuntimeError("boom"))
    message.options["retries"] = 1
    attempt_backend.store_attempt(message, ATTEMPT_STATUS_SUCCESS, ttl=60000)

    # When I read the attempts and mutate the returned structures
    records = attempt_backend.get_attempts(message)
    records.clear()
    records.append({"number": 99, "status": "tampered", "exn": {"type": "x", "msg": "y"}})

    # Then reading again returns the pristine, untouched records
    fresh = attempt_backend.get_attempts(message)
    assert [record["number"] for record in fresh] == [1, 2]
    assert fresh[0]["exn"] == {"type": "RuntimeError", "msg": "boom"}
    assert fresh[1]["exn"] is None


def test_attempt_and_result_ttls_are_configured_independently(attempt_backend):
    # Given a message
    message = Message(
        queue_name="default",
        actor_name="do_work",
        args=(),
        kwargs={},
        options={"retries": 0},
    )

    # When I store a terminal result and an attempt with different TTLs
    attempt_backend.store_result(message, 42, ttl=60000)
    attempt_backend.store_attempt(message, ATTEMPT_STATUS_SUCCESS, ttl=120000)

    result_key = attempt_backend.build_message_key(message)
    attempt_key = attempt_backend.build_message_attempt_key(message)
    client = attempt_backend.client if hasattr(attempt_backend, "client") else None

    if client is not None:
        # Redis: both keys carry their own millisecond TTLs
        result_ttl = client.pttl(result_key)
        attempt_ttl = client.pttl(attempt_key)
        assert 0 < result_ttl <= 60000
        assert 60000 < attempt_ttl <= 120000
    else:
        # Stub: the stored expirations reflect their own TTLs
        _, result_expiration = attempt_backend.results[result_key]
        _, attempt_expiration = attempt_backend.attempts[attempt_key]
        assert attempt_expiration - result_expiration == pytest.approx(60, abs=1)


def test_message_get_attempts_uses_inferred_backend(stub_broker, stub_worker, attempt_backend):
    # Given a broker with attempts enabled on the default broker
    stub_broker.add_middleware(Results(backend=attempt_backend, store_attempts=True))

    @dramatiq.actor
    def do_work():
        return None

    # When I send a message and wait for it
    message = do_work.send()
    stub_broker.join(do_work.queue_name)
    stub_worker.join()

    # Then I can read attempts without passing the backend explicitly
    records = message.get_attempts()
    assert records == [{"number": 1, "status": ATTEMPT_STATUS_SUCCESS, "exn": None}]


def test_attempt_ttl_option_can_be_set_per_actor(stub_broker, stub_worker, attempt_backend):
    # Given a middleware with a default attempt TTL
    stub_broker.add_middleware(Results(backend=attempt_backend, store_attempts=True, attempt_ttl=60000))

    # And an actor overriding it
    @dramatiq.actor(attempt_ttl=180000)
    def do_work():
        return None

    # When the message is processed
    message = do_work.send()
    stub_broker.join(do_work.queue_name)
    stub_worker.join()

    # Then the attempt was stored with the actor-level TTL
    attempt_key = attempt_backend.build_message_attempt_key(message)
    client = attempt_backend.client if hasattr(attempt_backend, "client") else None
    if client is not None:
        assert 60000 < client.pttl(attempt_key) <= 180000
    else:
        _, expiration = attempt_backend.attempts[attempt_key]
        assert expiration > time.monotonic()


class UnsupportedBackend(ResultBackend):
    """A result backend that deliberately doesn't implement attempts."""


def test_unsupported_backends_reject_attempt_storage_and_keep_working():
    # Given a backend that doesn't support attempts
    backend = UnsupportedBackend()
    assert backend.supports_store_attempts is False

    message = Message(
        queue_name="default",
        actor_name="do_work",
        args=(),
        kwargs={},
        options={"retries": 0},
    )

    # Then storing and reading attempts raises NotImplementedError
    with pytest.raises(NotImplementedError):
        backend.store_attempt(message, ATTEMPT_STATUS_SUCCESS, ttl=60000)
    with pytest.raises(NotImplementedError):
        backend.get_attempts(message)

    # But terminal results keep using the usual path
    assert callable(backend.store_result)


def test_middleware_warns_when_backend_does_not_support_attempts(stub_broker, stub_worker):
    # Given a backend that doesn't support attempts
    backend = UnsupportedBackend()
    stub_broker.add_middleware(Results(backend=backend, store_attempts=True))

    @dramatiq.actor
    def do_work():
        return None

    # When the actor runs with attempts enabled
    with patch("logging.Logger.warning") as warning_mock:
        do_work.send()
        stub_broker.join(do_work.queue_name)
        stub_worker.join()

        # Then a warning is emitted and no attempt data is written
        messages = [args[0] for _, args, _ in warning_mock.mock_calls]
        assert any("does not support it" in msg for msg in messages)

    with pytest.raises(NotImplementedError):
        do_work.message().get_attempts(backend=backend)
