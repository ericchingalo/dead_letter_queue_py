import os
from datetime import datetime
from dotenv import load_dotenv
import aio_pika
import json
from fastapi import APIRouter

from app.core.constants import dlq_name, main_exchange_name, main_routing_key

load_dotenv()
url = os.getenv("RABBITMQ_URL")

router = APIRouter(prefix="/dlq")

MAX_RETRIES = 3


@router.get("/")
async def get_failed_tasks(limit: int = 10):
    """
    Retrieve failed tasks from DLQ without consuming them.
    Uses nack(requeue=True) to keep messages in the queue.
    """
    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel()
    queue = await channel.get_queue(dlq_name)

    messages = []

    try:
        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                try:
                    task_data = json.loads(message.body.decode())
                    messages.append(task_data)
                    # NACK with requeue to keep message in queue for inspection
                    await message.nack(requeue=True)
                except json.JSONDecodeError:
                    await message.nack(requeue=True)

                if len(messages) >= limit:
                    break
    finally:
        await connection.close()

    return {
        "page_size": limit,
        "total_count": len(messages),
        "failed_tasks": messages
    }


@router.post("/retry")
async def retry_failed_tasks(limit: int = 10, reset_count: bool = False):
    """
    Retry failed tasks from DLQ.

    Args:
        limit: Number of messages to retry
        reset_count: If True, reset retry counter to 0
    """
    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel()

    dlq = await channel.get_queue(dlq_name)
    main_exchange = await channel.get_exchange(main_exchange_name)

    retried = []
    not_retried = []

    try:
        async with dlq.iterator() as queue_iter:
            async for message in queue_iter:
                try:
                    payload = json.loads(message.body.decode())
                    retry_count = payload.get('_retry_count', 0)

                    # Check if max retries exceeded
                    if retry_count >= MAX_RETRIES and not reset_count:
                        not_retried.append({
                            "task_id": payload.get('task_id'),
                            "reason": f"Max retries ({MAX_RETRIES}) exceeded",
                            "retry_count": retry_count
                        })
                        # Keep in DLQ
                        await message.nack(requeue=True)
                    else:
                        # Reset retry count if requested
                        if reset_count:
                            payload['_retry_count'] = 0
                        else:
                            payload['_retry_count'] = retry_count + 1

                        # Add retry metadata
                        payload['_last_retry'] = datetime.now().isoformat()

                        # Re-publish to main queue
                        retry_message = aio_pika.Message(
                            body=json.dumps(payload).encode(),
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT
                        )
                        await main_exchange.publish(
                            retry_message,
                            routing_key=main_routing_key
                        )

                        retried.append({
                            "task_id": payload.get('task_id'),
                            "retry_count": payload['_retry_count']
                        })

                        # Only ACK after successful republish
                        await message.ack()

                except json.JSONDecodeError as e:
                    # Corrupted message, acknowledge and discard
                    await message.ack()
                    not_retried.append({
                        "error": "Invalid JSON",
                        "reason": str(e)
                    })

                if len(retried) + len(not_retried) >= limit:
                    break
    finally:
        await connection.close()

    return {
        "retried_count": len(retried),
        "not_retried_count": len(not_retried),
        "retried_tasks": retried,
        "not_retried_tasks": not_retried
    }


@router.post("/purge")
async def purge_dlq():
    """
    Purge all messages from DLQ (use with caution).
    """
    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel()
    queue = await channel.get_queue(dlq_name)

    purged_count = 0
    try:
        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                await message.ack()
                purged_count += 1
    finally:
        await connection.close()

    return {
        "message": "DLQ purged",
        "purged_count": purged_count
    }


@router.get("/stats")
async def get_dlq_stats():
    """
    Get statistics about the DLQ.
    """
    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel()
    queue = await channel.get_queue(dlq_name)


    await connection.close()

    return {
        "queue_name": dlq_name,
        "max_retries": MAX_RETRIES,
        "note": "Use GET /dlq to view failed tasks and their details"
    }