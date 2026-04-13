import aio_pika
import os
from dotenv import load_dotenv

load_dotenv()
url = os.getenv("RABBITMQ_URL")


async def setup():
    connection = await aio_pika.connect(url)
    channel = await connection.channel()

    # dlx
    dlx_name = "DLX_EXCHANGE"
    dlq_name = "DLQ_QUEUE"
    dlq_routing_key = "DLQ_ROUTING_KEY"
    dlx = await channel.declare_exchange(dlx_name)
    dlq = await channel.declare_queue(dlq_name)

    # bind dlq to dlx
    await dlq.bind(dlx, dlq_routing_key)

    # main queue
    main_exchange_name = "MAIN_EXCHANGE"
    main_queue_name = "MAIN_QUEUE"
    main_routing_key = "MAIN_ROUTING_KEY"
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