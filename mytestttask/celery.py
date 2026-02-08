import logging
import os

from urllib.parse import urlparse

import boto3
from celery import Celery
from celery.schedules import crontab
from django.conf import settings


from redis import StrictRedis
import redis.exceptions

import httpx

from . import models

API_HOST = "http://example.com"

# Get an instance of a logger named after the current module
logger = logging.getLogger(__name__)


dynamo = boto3.client('dynamodb', verify=False, endpoint_url=settings.AWS_ENDPOINT_URL)
messagesddb = dynamodb.Table('Messages')


url = urlparse(settings.REDIS_URL_FOR_LOCKS)
redis = StrictRedis(host=url.hostname, port=url.port)

# Set the default Django settings module for the 'celery' program.
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'mytestttask.settings')

app = Celery('proj')

# Using a string here means the worker doesn't have to serialize
# the configuration object to child processes.
# - namespace='CELERY' means all celery-related configuration keys
#   should have a `CELERY_` prefix.
app.config_from_object('django.conf:settings', namespace='CELERY')

# Load task modules from all registered Django apps.
app.autodiscover_tasks()

app.conf.beat_schedule = {
    # Executes every minute
    'list-chats-every-min': {
        'task': 'process_chats_list',
        # 'schedule': crontab(hour="*", minute=0),
        'schedule': crontab(minute="*"),
        # 'args': (16, 16),
    },
}



@app.task(bind=True, ignore_result=True, name="list_chats")
def process_chats_list(self):
    """
    Main task that is scheduled to run in intervals.

    """
    response = _process_chats_list(f"{API_HOST}/api/v1/chats")
    while 'next_cursor' in response:
        response = _process_chats_list(f"{API_HOST}/api/v1/chats?cursor={response['next_cursor']}")


def _process_chats_list(url: str):
    """
    Expects Response:
    {
        "items": [
            {
                "id": "chat_123",
                "customer_id": "cust_999",
                "last_message": {
                    "id": "msg_555",
                    "text": "Hello!",
                    "created_at": "2024-05-20T10:00:00Z"
                }
            }
        ],
        "next_cursor": "NDI="
    }
    """

    httpresponse = httpx.get(url)
    httpresponse.raise_for_status()
    response = httpresponse.json()

    for chat in response['items']:

        models.Chat.get_or_create(
            external_id=chat['id'],
            last_message_id=chat['last_message']['id'],
            last_message_at=chat['last_message']['created_at'],
        )

        save_customer(chat['customer_id'])

        # Schedule task to fetch new chat messages and store to dynamo.
        fetch_chat_messages_to_dynamo.delay(chat['id'])

    return response


def save_customer(customer_id: str):
    """
    Expected response:
    {
        "id": "cust_999",
        "name": "John Doe",
        "avatar_url": "https://example.com/photo.jpg"
    }
    """
    httpresponse = httpx.get(f"/api/v1/customers/{customer_id}")
    httpresponse.raise_for_status()
    response = httpresponse.json()

    models.Customer.get_or_create(
        external_id=response['id'],
        name=response['name'],
        avatar_url=response['avatar_url']
    )


@app.task(bind=True, ignore_result=True, name="fetch_chat_messages")
def fetch_chat_messages_to_dynamo(self, chat_id: str):
    """
    Retrieve all new messages and store to dynamo.
    On success, update Chat SQL table with last message creation time.
    This task is scheduled by _process_chats_list() task.

    If error occurs during saving dynamodb messages, do not modify state in SQL.
    Will try again next time when task is scheduled by _process_chats_list().

    Only one task for any particular chat can be executed at the same time.
    Which is ensured by redis lock.
    """
    lock = redis.lock(f'fetch_chat_messages {chat_id}', timeout=60)
    have_lock = lock.acquire(blocking_timeout=0)

    if not have_lock:
        return  # Same task already executing

    chat = models.Chat.get(external_id=chat_id)

    if chat.last_message_in_dynamo_at:
        # Fetch only new messages.
        url = f"/api/v1/chats/{chat_id}?from_time={chat.last_message_in_dynamo_at.isoformat()}"
    else:
        # No messages stored yet, fetch all.
        url = f"/api/v1/chats/{chat_id}"

    try:
        httpresponse = httpx.get(url)
        httpresponse.raise_for_status()
        response = httpresponse.json()

        # Upsert messages into dynamodb (TODO: 25 is a limit for batch_writer)
        with messagesddb.batch_writer() as batch:
            for item in response:
                batch.put_item(Item=item)

        # No exceptions occured during population of dynamodb messages.
        # Update chat SQL table with the most recent message stored in dynamo.
        chat.last_message_in_dynamo_at = response[-1]['created_at']
        chat.save()

    except:
        # logger
        raise

    finally:

        try:
            lock.release()
        except redis.exceptions.LockError as err:
            # Lock already expired
            logger.warning(err)

