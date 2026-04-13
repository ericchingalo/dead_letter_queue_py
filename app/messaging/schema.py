from pydantic import BaseModel
from typing import Dict, Any


class TaskMessage(BaseModel):
    task_id: str
    data: Dict[str, Any]