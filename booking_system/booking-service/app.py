from kafka_consumer import BookingEventConsumer
import time


def main():
    consumer = BookingEventConsumer()

    # Бесконечный цикл с переподключением при ошибках
    while True:
        try:
            consumer.start_consuming()
        except Exception as e:
            print(f"Consumer error: {e}. Restarting in 10 seconds...")
            time.sleep(10)


if __name__ == "__main__":
    main()