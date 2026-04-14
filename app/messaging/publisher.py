import aio_pika
import json

from app.core.constants import main_exchange_name, main_routing_key


class Publisher(object):
    def __init__(self, channel):
        self.channel = channel

    async def publish(self, payload: dict):
        try:
            exchange = await self.channel.get_exchange(main_exchange_name)
            message = aio_pika.Message(
                body=json.dumps(payload).encode(),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT
            )
            await exchange.publish(message, routing_key=main_routing_key)
        except Exception as e:
            print(f"Failed to publish message: {e}")
            raise e
