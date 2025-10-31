from fastapi import FastAPI, Depends, HTTPException, status
from sqlalchemy.orm import Session
from datetime import datetime
import uuid

from database import get_db, Booking
from models import BookingCreate, BookingResponse, KafkaBookingEvent
from kafka_producer import BookingEventProducer

app = FastAPI(title="API Service", version="1.0.0")
event_producer = BookingEventProducer()


@app.post("/bookings", response_model=BookingResponse, status_code=status.HTTP_201_CREATED)
async def create_booking(
        booking_data: BookingCreate,
        db: Session = Depends(get_db)
):
    """
    Создаем новую бронь и отправляет событие в Kafka для проверки доступности
    разделяем создание заявки и бизнес-логику проверки доступности
    """
    try:
        # Создаем запись брони в базе
        db_booking = Booking(
            restaurant_id=booking_data.restaurant_id,
            booking_time=booking_data.booking_time,
            number_of_guests=booking_data.number_of_guests,
            customer_name=booking_data.customer_name,
            customer_phone=booking_data.customer_phone,
            status=BookingStatus.CREATED
        )

        db.add(db_booking)
        db.commit()
        db.refresh(db_booking)

        # Создаем событие для Kafka
        event = KafkaBookingEvent(
            booking_id=db_booking.id,
            restaurant_id=db_booking.restaurant_id,
            booking_time=db_booking.booking_time,
            number_of_guests=db_booking.number_of_guests
        )

        # Отправляем событие
        event_producer.send_booking_event(event.dict())

        return db_booking

    except Exception as e:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to create booking: {str(e)}"
        )


@app.get("/bookings/{booking_id}", response_model=BookingResponse)
async def get_booking(booking_id: int, db: Session = Depends(get_db)):
    """
    Получает информацию о брони по ID
    озволяет клиентам отслеживать статус своих бронирований
    """
    booking = db.query(Booking).filter(Booking.id == booking_id).first()
    if not booking:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Booking not found"
        )
    return booking