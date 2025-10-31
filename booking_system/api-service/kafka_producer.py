
from kafka import KafkaProducer
import json
import os


class BookingEventProducer:
    def __init__(self):
        self.kafka_broker = os.getenv("KAFKA_BROKER", "localhost:9092")
        self.topic = "booking-events"
        self.producer = KafkaProducer(
            bootstrap_servers=[self.kafka_broker],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            retries=5
        )

    def send_booking_event(self, event_data: dict):
        """
        Отправляет событие о создании брони в Kafka
         для асинхронной обработки бронирования без блокировки клиента
        """
        try:
            future = self.producer.send(self.topic, event_data)
            future.get(timeout=10)  # Ожидаем подтверждение
            print(f"Event sent to Kafka: {event_data}")
        except Exception as e:
            print(f"Failed to send event to Kafka: {e}")
            raise