import asyncio
import aio_pika
import json
import random
import os
from datetime import datetime
from dotenv import load_dotenv

from app.core.constants import main_exchange_name, main_queue_name

load_dotenv()
url = os.getenv("RABBITMQ_URL")
MAX_RETRIES = 3

async def process_task(task):
    """
    Simulate task processing with random failures.
    Returns True if successful, False otherwise.
    """
    print(f"⚙️ Processing: {task}")

    if random.choice([True, False]):
        raise Exception("Random failure simulated")

    return True

async def worker():
    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel()

    # Get the main queue (not exchange!)
    queue = await channel.get_queue(main_queue_name)

    print(f"✅ Worker listening on queue: {main_queue_name}")

    async with queue.iterator() as queue_iter:
        async for message in queue_iter:
            async with message.process(ignore_processed=True):
                try:
                    task = json.loads(message.body.decode())
                    retry_count = task.get('_retry_count', 0)

                    # Check if max retries exceeded
                    if retry_count >= MAX_RETRIES:
                        print(f"❌ Max retries ({MAX_RETRIES}) exceeded for task: {task['task_id']}")
                        await message.nack(requeue=False)  # Send to DLQ
                        continue

                    print(f"[Attempt {retry_count + 1}/{MAX_RETRIES}] Processing task: {task['task_id']}")
                    await process_task(task)
                    print(f"✅ Success: {task['task_id']}")
                    await message.ack()

                except Exception as e:
                    task = json.loads(message.body.decode())
                    retry_count = task.get('_retry_count', 0)
                    print(f"❌ Failed: {task['task_id']} | Error: {e}")

                    # Update retry metadata
                    task['_retry_count'] = retry_count + 1
                    task['_last_error'] = str(e)
                    task['_last_attempt'] = datetime.now().isoformat()

                    if task['_retry_count'] < MAX_RETRIES:
                        print(f"↻ Requeueing for retry (attempt {task['_retry_count'] + 1}/{MAX_RETRIES})")
                        # Requeue with updated metadata
                        retry_message = aio_pika.Message(
                            body=json.dumps(task).encode(),
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT
                        )
                        exchange = channel.get_exchange(main_exchange_name)
                        await exchange.publish(retry_message, routing_key="MAIN_ROUTING_KEY")
                        await message.ack()
                    else:
                        print(f"🔴 Moving to DLQ after {task['_retry_count']} attempts")
                        await message.nack(requeue=False)  # Send to DLQ


asyncio.run(worker())