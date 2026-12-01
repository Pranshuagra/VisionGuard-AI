
import redis
import json
import logging
import os
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_STREAM = os.getenv("REDIS_STREAM", "visionguard:events")


redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    decode_responses=True,
    socket_connect_timeout=5,
    socket_timeout=15,
    health_check_interval=30
)


def test_redis_connection():
    try:
        return redis_client.ping()
    except redis.RedisError:
        logger.exception("Redis connection failed")
        return False


def publish_event(event_data: dict):
    try:
        message = {
            key: str(value) if value is not None else ""
            for key, value in event_data.items()
        }

        message_id = redis_client.xadd(
            REDIS_STREAM,
            message,
            maxlen=10000,
            approximate=True
        )

        logger.info("Event published to Redis: %s", message_id)
        return message_id

    except redis.RedisError:
        logger.exception("Failed to publish event")
        return None


def consume_events(last_id="0-0", count=10, block=5000):
    try:
        events = redis_client.xread(
            {REDIS_STREAM: last_id},
            count=count,
            block=block
        )

        return events

    except redis.RedisError:
        logger.exception("Failed to consume Redis events")
        return []
