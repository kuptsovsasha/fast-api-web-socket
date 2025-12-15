from typing import Optional

from pydantic import BaseModel


class NotificationMessage(BaseModel):
    type: str
    message: str
    timestamp: str
    worker_id: Optional[str] = None


class BroadcastInMessage(BaseModel):
    message: str


class BroadcastOutMessage(BaseModel):
    status: str = "success"
    worker_id: Optional[str] = None
    global_connections: Optional[int] = None
