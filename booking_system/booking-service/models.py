# Тут у нас будут находиться общие модели для обоих сервисов
from enum import Enum
from datetime import datetime
from pydantic import BaseModel

class BookingStatus(str, Enum):
    CREATED = "CREATED"
    CHECKING_AVAILABILITY = "CHECKING_AVAILABILITY"
    CONFIRMED = "CONFIRMED"
    REJECTED = "REJECTED"

class BookingCreate(BaseModel):
    restaurant_id: int
    booking_time: datetime
    number_of_guests: int
    customer_name: str
    customer_phone: str

class BookingResponse(BaseModel):
    id: int
    restaurant_id: int
    booking_time: datetime
    number_of_guests: int
    status: BookingStatus
    customer_name: str
    customer_phone: str
    created_at: datetime
    updated_at: datetime

class KafkaBookingEvent(BaseModel):
    booking_id: int
    restaurant_id: int
    booking_time: datetime
    number_of_guests: int
    event_type: str = "BOOKING_CREATED"