from fastapi import APIRouter, Depends
from app.messaging.publisher import Publisher
from app.messaging.connection import rabbitmq
from app.messaging.schema import TaskMessage

router = APIRouter()

def get_publisher():
    return Publisher(rabbitmq.channel)

@router.post("/tasks")
async def create_task(task: TaskMessage, publisher: Publisher = Depends(get_publisher)):
    await publisher.publish(task.model_dump())
    return {"message": "Task sent"}