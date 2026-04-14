import os
from dotenv import load_dotenv
import aio_pika
import json
from fastapi import APIRouter

from app.core.constants import dlq_name, main_exchange_name, main_routing_key

load_dotenv()
url = os.getenv("RABBITMQ_URL")

router = APIRouter(prefix="/dlq")


@router.get("/")
async def get_failed_tasks(limit: int = 10):
    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel()
    queue = await channel.get_queue(dlq_name)

    messages = []

    async with queue.iterator() as queue_iter:
        async for message in queue_iter:
            messages.append(json.loads(message.body.decode()))
            await message.ack()
            if len(messages) >= limit:
                break

    await connection.close()

    return { "page_size": limit, "total_count": len(messages), "failed_tasks": messages}

@router.post("/retry")
async def retry_failed_tasks(limit: int = 10):
    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel()

    dlq = await channel.get_queue(dlq_name)
    main_exchange = await channel.get_exchange(main_exchange_name)

    retried = []

    async with dlq.iterator() as queue_iter:
        async for message in queue_iter:
            payload = json.loads(message.body.decode())

            # Re-publish to main queue
            await main_exchange.publish(
                aio_pika.Message(body=message.body),
                routing_key=main_routing_key
            )

            retried.append(payload)

            await message.ack()

            if len(retried) >= limit:
                break

    await connection.close()

    return {
        "retried_count": len(retried),
        "tasks": retried
    }