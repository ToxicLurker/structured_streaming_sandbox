import json
import os
import time
from datetime import datetime, timezone
import logging

OUTPUT_DIR = "/app/data/input"
# INTERVAL = int(os.getenv("INTERVAL", 2))
INTERVAL = 5

os.makedirs(OUTPUT_DIR, exist_ok=True)


counter = 0
while True:
    counter += 1
    filename = f"data_{datetime.now().strftime("%Y_%m_%d_%H_%M_%S")}.json"
    filepath = os.path.join(OUTPUT_DIR, filename)

    payload = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "user_id": f"user_{counter % 5}",
        "event": "click",
        "value": counter
    }

    with open(filepath, "w") as f:
        json.dump(payload, f)

    print(f"[Producer] ✅ Сгенерирован файл: {filename}")
    time.sleep(INTERVAL)