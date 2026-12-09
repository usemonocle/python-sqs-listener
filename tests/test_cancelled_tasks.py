import asyncio
import contextlib
import json
import logging

from sqs_listener.asyncio import AsyncSqsListener

QUEUE = 'cancel-probe-queue'
MESSAGE_ID = 'cancel-probe-message-id'
LISTENER_LOGGER = 'async_sqs_listener'


class OneMessageClient:
    def __init__(self):
        self.delivered = False
        self.deleted = []

    async def receive_message(self, **kwargs):
        if self.delivered:
            return {}
        self.delivered = True
        return {'Messages': [{'ReceiptHandle': 'rh', 'Body': json.dumps({}), 'MessageId': MESSAGE_ID}]}

    async def delete_message(self, QueueUrl, ReceiptHandle):
        self.deleted.append(ReceiptHandle)


class BlockingListener(AsyncSqsListener):
    def __init__(self):
        super().__init__(QUEUE, interval=0.01)
        self.handler_started = asyncio.Event()

    async def handle_message(self, body, attributes, messages_attributes):
        self.handler_started.set()
        await asyncio.Event().wait()


def _errors(records):
    return [r for r in records if r.levelno >= logging.ERROR]


def test_a_handler_cancelled_by_shutdown_logs_no_error(caplog):
    caplog.set_level(logging.DEBUG)
    client = OneMessageClient()

    async def stop_with_one_handler_in_flight():
        listener = BlockingListener()
        listening = asyncio.create_task(listener._start_listening(client))
        await listener.handler_started.wait()
        listener.stop()
        await asyncio.wait({listening}, timeout=0.2)
        listening.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await listening

    asyncio.run(stop_with_one_handler_in_flight())

    assert _errors(caplog.records) == []
    [shutdown_record] = [r for r in caplog.records
                         if r.name == LISTENER_LOGGER and r.levelno >= logging.WARNING]
    assert shutdown_record.levelno == logging.WARNING
    assert MESSAGE_ID in shutdown_record.getMessage()
    assert shutdown_record.exc_info is None
    assert client.deleted == []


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
