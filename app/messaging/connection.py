import asyncio
import os
import aio_pika
from dotenv import load_dotenv

load_dotenv()
url = os.getenv("RABBITMQ_URL")

class RabbitMQ:
    def __init__(self):
        self.connection = None
        self.channel = None

    async def close(self):
        if self.connection:
            await self.connection.close()

    async def connect(self):
        try:
            self.connection = await aio_pika.connect_robust(url=url)
            self.channel = await self.connection.channel()
            print('Connected Successfully to RabbitMQ ✅')

        except Exception as e:
            print(f"Failed to connect to RabbitMQ: {e}")
            raise e

rabbitmq = RabbitMQ()
