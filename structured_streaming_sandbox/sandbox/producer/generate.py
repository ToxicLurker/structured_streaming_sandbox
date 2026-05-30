import json
import os
import time
from datetime import datetime, timezone
import logging
import random
from confluent_kafka import Producer
import string

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "user_events")
USER_NAME_TOPIC = os.getenv("USER_NAME_TOPIC", "user_names")
INTERVAL = int(os.getenv("INTERVAL", 2))

def delivery_report(err, msg):
    if err is not None:
        logger.error(f"❌ Ошибка доставки: {err}")
    else:
        logger.debug(f"✅ Доставлено в {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")

def main():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "data-generator"
    })
    logger.info(f"🚀 Producer запущен. Подключение к {BOOTSTRAP_SERVERS} | Топик: {TOPIC}")

    counter = 0
    try:
        while True:
            counter += 1
            payload = {
                "timestamp": datetime.now(timezone.utc).strftime("yyyy-MM-dd HH:mm:ss"),
                "user_id": f"user_{counter % 5}",
                "event": "click",
                "value": counter
            }

            producer.produce(
                topic=TOPIC,
                value=json.dumps(payload).encode("utf-8"),
                key=f"user_{counter % 5}".encode("utf-8"),
                callback=delivery_report
            )
            producer.poll(0)  # Обработка коллбэков доставки
            logger.info(f"[Producer] ✅ Отправлено: {payload}")
            if counter % 30 == 0:
                for i in range(5):
                    payload = {
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                        "user_id": f"user_{counter % 5}",
                        "name": f"{random.choice(string.ascii_letters)}{str(i)}"
                    }
                    producer.produce(
                        topic=USER_NAME_TOPIC,
                        value=json.dumps(payload).encode("utf-8")
                    )
            time.sleep(INTERVAL)
            
    except KeyboardInterrupt:
        logger.info("⏹️  Остановка по сигналу...")
    finally:
        logger.info("🧹 Очистка буфера сообщений...")
        producer.flush(timeout=10)
        logger.info("👋 Producer закрыт.")

if __name__ == "__main__":
    main()