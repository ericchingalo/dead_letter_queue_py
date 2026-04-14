import aio_pika
import os
from dotenv import load_dotenv

from app.core.constants import (dlx_name,
                                dlq_routing_key,
                                dlq_name,
                                main_exchange_name,
                                main_queue_name,
                                main_routing_key)

load_dotenv()
url = os.getenv("RABBITMQ_URL")


async def setup():
    connection = await aio_pika.connect(url)
    channel = await connection.channel()

    # Create Dead Letter Exchange (DLX) and Queue (DLQ)
    dlx = await channel.declare_exchange(dlx_name, durable=True)
    dlq = await channel.declare_queue(
        dlq_name,
        durable=True,
        arguments={
            "x-message-ttl": 604800000  # 7 days in milliseconds
        }
    )

    # Bind DLQ to DLX
    await dlq.bind(dlx, dlq_routing_key)

    # Create main queue with DLX binding
    main_exchange = await channel.declare_exchange(main_exchange_name, durable=True)
    main_queue = await channel.declare_queue(
        main_queue_name,
        durable=True,
        arguments={
            "x-dead-letter-exchange": dlx_name,
            "x-dead-letter-routing-key": dlq_routing_key,
            "x-message-ttl": 86400000  # 24 hours in milliseconds
        }
    )

    # Bind main queue to main exchange
    await main_queue.bind(main_exchange, main_routing_key)

    print("✅ Setup complete: Exchanges and queues created and bound successfully.")
    print(f"   • Main Queue: {main_queue_name} (TTL: 24h)")
    print(f"   • Dead Letter Queue: {dlq_name} (TTL: 7d)")
    await connection.close()

if __name__ == "__main__":
    import asyncio
    asyncio.run(setup())