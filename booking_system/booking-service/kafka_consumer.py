from kafka import KafkaConsumer
import json
import os
from sqlalchemy.orm import Session
from datetime import datetime, timedelta

from database import Booking, get_db
from models import BookingStatus, KafkaBookingEvent


class BookingEventConsumer:
    def __init__(self):
        self.kafka_broker = os.getenv("KAFKA_BROKER", "localhost:9092")
        self.topic = "booking-events"
        self.consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=[self.kafka_broker],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='booking-service-group',
            enable_auto_commit=True
        )

    def start_consuming(self):
        """
        Запускаем бесконечный цикл потребления событий из Kafka
        обработка событий в реальном времени по мере их поступления
        """
        print("Starting Kafka consumer...")
        for message in self.consumer:
            try:
                event_data = message.value
                print(f"Received event: {event_data}")

                # Обрабатываем событие
                self.process_booking_event(event_data)

            except Exception as e:
                print(f"Error processing event: {e}")

    def process_booking_event(self, event_data: dict):
        """
        Обрабатывает событие бронирования: проверяет доступность и обновляет статус
        инкапсулирует бизнес-логику проверки доступности столиков
        """
        db = next(get_db())
        try:
            booking_id = event_data['booking_id']

            # Обновляем статус на "проверка доступности"
            booking = db.query(Booking).filter(Booking.id == booking_id).first()
            if not booking:
                print(f"Booking {booking_id} not found")
                return

            booking.status = BookingStatus.CHECKING_AVAILABILITY
            db.commit()

            # Проверяем доступность
            is_available = self.check_availability(
                db,
                event_data['restaurant_id'],
                event_data['booking_time'],
                event_data['number_of_guests'],
                booking_id  # исключаем текущую бронь из проверки
            )

            # Обновляем статус в зависимости от результата проверки
            if is_available:
                booking.status = BookingStatus.CONFIRMED
                print(f"Booking {booking_id} confirmed")
            else:
                booking.status = BookingStatus.REJECTED
                print(f"Booking {booking_id} rejected")

            db.commit()

        except Exception as e:
            db.rollback()
            print(f"Error processing booking event: {e}")
        finally:
            db.close()

    def check_availability(
            self,
            db: Session,
            restaurant_id: int,
            booking_time: datetime,
            number_of_guests: int,
            current_booking_id: int
    ) -> bool:
        """
        Проверяет доступность столиков в ресторане на указанное время
        реализует бизнес-правило - только одна бронь на ресторан в одно время

        Тут я укажу логику:
        - Ищем подтвержденные брони в том же ресторане на то же время
        - Если находим - отклоняем текущую бронь
        - Если нет - подтверждаем
        """
        try:
            # Приводим время к началу часа для группировки
            booking_time_start = booking_time.replace(minute=0, second=0, microsecond=0)
            booking_time_end = booking_time_start + timedelta(hours=1)

            # Ищем конфликтующие подтвержденные брони
            conflicting_booking = db.query(Booking).filter(
                and_(
                    Booking.restaurant_id == restaurant_id,
                    Booking.status == BookingStatus.CONFIRMED,
                    Booking.booking_time >= booking_time_start,
                    Booking.booking_time < booking_time_end,
                    Booking.id != current_booking_id  # исключаем текущую бронь
                )
            ).first()

            # Если нашли конфликтующую бронь - отклоняем
            if conflicting_booking:
                print(f"Conflict found with booking {conflicting_booking.id}")
                return False

            return True

        except Exception as e:
            print(f"Error checking availability: {e}")
            return False