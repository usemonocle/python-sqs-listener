import asyncio
import contextlib
import json
import logging

import pytest

from sqs_listener.asyncio import AsyncSqsListener

QUEUE = 'cancel-probe-queue'
MESSAGE_ID = 'cancel-probe-message-id'
LISTENER_LOGGER = 'async_sqs_listener'


class OneMessageClient:
    def __init__(self, on_delivery=None):
        self.delivered = False
        self.deleted = []
        self.on_delivery = on_delivery

    async def receive_message(self, **kwargs):
        if self.delivered:
            return {}
        self.delivered = True
        if self.on_delivery:
            self.on_delivery()
        return {'Messages': [{'ReceiptHandle': 'rh', 'Body': json.dumps({}), 'MessageId': MESSAGE_ID}]}

    async def delete_message(self, QueueUrl, ReceiptHandle):
        self.deleted.append(ReceiptHandle)


class BlockingListener(AsyncSqsListener):
    def __init__(self):
        super().__init__(QUEUE, interval=0.01)
        self.handler_started = asyncio.Event()
        self.cleanup_finished = asyncio.Event()

    async def handle_message(self, body, attributes, messages_attributes):
        self.handler_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleanup = asyncio.Event()
            asyncio.get_running_loop().call_soon(cleanup.set)
            await cleanup.wait()
            self.cleanup_finished.set()


def _errors(records):
    return [r for r in records if r.levelno >= logging.ERROR]


@pytest.mark.parametrize('during_drain', [True, False], ids=['draining', 'polling'])
def test_shutdown_cancels_and_joins_the_handler_without_error(caplog, during_drain):
    caplog.set_level(logging.DEBUG)

    async def stop_with_one_handler_in_flight():
        listener = BlockingListener()
        client = OneMessageClient(on_delivery=listener.stop if during_drain else None)
        listening = asyncio.create_task(listener._start_listening(client))
        await listener.handler_started.wait()
        [handler] = listener._tasks
        listener.stop()
        listening.cancel()
        await asyncio.wait({listening}, timeout=1)
        assert listening.cancelled()
        assert listener.cleanup_finished.is_set()
        assert handler.cancelled()
        assert not listener._tasks
        assert client.deleted == []

    asyncio.run(stop_with_one_handler_in_flight())

    assert _errors(caplog.records) == []
    [shutdown_record] = [r for r in caplog.records
                         if r.name == LISTENER_LOGGER and r.levelno >= logging.WARNING]
    assert shutdown_record.levelno == logging.WARNING
    assert MESSAGE_ID in shutdown_record.getMessage()
    assert shutdown_record.exc_info is None


def test_a_handler_cancelled_while_running_logs_an_error(caplog):
    caplog.set_level(logging.DEBUG)
    client = OneMessageClient()

    async def cancel_the_handler_while_listening():
        listener = BlockingListener()
        listening = asyncio.create_task(listener._start_listening(client))
        await listener.handler_started.wait()
        [handler] = listener._tasks
        handler.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await handler
        await asyncio.sleep(0)
        listener.stop()
        await listening

    asyncio.run(cancel_the_handler_while_listening())

    errors = [r for r in _errors(caplog.records) if r.name == LISTENER_LOGGER]
    assert len(errors) == 1
    assert MESSAGE_ID in errors[0].getMessage()
    assert 'CancelledError' in errors[0].msg
    assert client.deleted == []
