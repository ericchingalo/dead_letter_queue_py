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

    dlx = await channel.declare_exchange(dlx_name)
    dlq = await channel.declare_queue(dlq_name)

    # bind dlq to dlx
    await dlq.bind(dlx, dlq_routing_key)

    # main queue
    main_exchange = await channel.declare_exchange(main_exchange_name)
    main_queue = await channel.declare_queue(
        main_queue_name,
        durable=True,
        arguments={
            "x-dead-letter-exchange": dlx_name,
            "x-dead-letter-routing-key": dlq_routing_key
        }
    )

    # bind main queue to main exchange
    await main_queue.bind(main_exchange, main_routing_key)

    print("Setup complete ✅: Exchanges and queues created and bound successfully.")
    await connection.close()

if __name__ == "__main__":
    import asyncio
    asyncio.run(setup())