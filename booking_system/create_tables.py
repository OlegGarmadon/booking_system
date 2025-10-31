import sys
import os
from datetime import datetime
from enum import Enum
import time

from sqlalchemy import create_engine, Column, Integer, String, DateTime
from sqlalchemy.orm import declarative_base

# Настройки базы данных - используем localhost для подключения с хоста
DATABASE_URL = "postgresql://postgres:password@localhost:5432/booking_system"


# Ждем пока база данных станет доступна
def wait_for_db():
    for i in range(15):  # Увеличиваем количество попыток
        try:
            engine = create_engine(DATABASE_URL)
            connection = engine.connect()
            connection.close()
            print("✅ Database connection successful!")
            return True
        except Exception as e:
            print(f"⏳ Waiting for database... ({i + 1}/15)")
            time.sleep(2)  # Увеличиваем задержку
    return False


# Создаем движок и базовый класс
engine = create_engine(DATABASE_URL)
Base = declarative_base()


# Определяем Enum для статусов
class BookingStatus(str, Enum):
    CREATED = "CREATED"
    CHECKING_AVAILABILITY = "CHECKING_AVAILABILITY"
    CONFIRMED = "CONFIRMED"
    REJECTED = "REJECTED"


# Модель Booking
class Booking(Base):
    __tablename__ = "bookings"

    id = Column(Integer, primary_key=True, index=True)
    restaurant_id = Column(Integer, nullable=False)
    booking_time = Column(DateTime, nullable=False)
    number_of_guests = Column(Integer, nullable=False)
    status = Column(String(50), default=BookingStatus.CREATED.value)  # Используем String вместо Enum для простоты
    customer_name = Column(String(100), nullable=False)
    customer_phone = Column(String(20), nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


if __name__ == "__main__":
    print("🚀 Starting database setup...")

    # Ждем пока база данных станет доступна
    if not wait_for_db():
        print("❌ Failed to connect to database after 30 seconds")
        print("💡 Troubleshooting tips:")
        print("   1. Run: docker-compose ps (check if postgres is running)")
        print("   2. Run: docker-compose logs postgres (check postgres logs)")
        print("   3. Run: netstat -an | grep 5432 (check if port 5432 is listening)")
        sys.exit(1)

    try:
        # Создаем таблицы
        Base.metadata.create_all(bind=engine)
        print("✅ Database tables created successfully!")
    except Exception as e:
        print(f"❌ Error creating tables: {e}")