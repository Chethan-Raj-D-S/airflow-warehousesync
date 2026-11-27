"""Data schemas for OLTP and OLAP entities."""
from datetime import datetime
from typing import Optional, Literal
from pydantic import BaseModel, Field

UserTier = Literal["free", "pro", "enterprise"]
TransactionStatus = Literal["completed", "refunded", "pending"]

class UserRecord(BaseModel):
    id: int
    name: str
    email: str
    tier: UserTier = "free"
    country: str = "IND"
    created_at: datetime
    updated_at: datetime
    version: int = 1

class CourseRecord(BaseModel):
    id: int
    title: str
    category: str
    price_cents: int
    created_at: datetime
    updated_at: datetime
    is_active: bool = True

class TransactionRecord(BaseModel):
    id: int
    user_id: int
    course_id: int
    amount_cents: int
    currency: str = "USD"
    status: TransactionStatus = "completed"
    created_at: datetime
    updated_at: datetime

class CDCWatermark(BaseModel):
    table_name: str
    last_synced_id: int = 0
    last_synced_timestamp: datetime = Field(default_factory=lambda: datetime(1970, 1, 1))
    records_synced: int = 0
    updated_at: datetime = Field(default_factory=datetime.utcnow)
