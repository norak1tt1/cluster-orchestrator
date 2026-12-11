import sys
import time
import uvicorn
from fastapi import FastAPI

app = FastAPI()

INSTANCE_ID = sys.argv[1] if len(sys.argv) > 1 else "unknown"
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 8001
START_TIME = time.time()

@app.get("/health")
def health():
    return {
        "status": "ok",
        "id": INSTANCE_ID,
        "uptime_sec": round(time.time() - START_TIME, 1)
    }

@app.get("/work")
def work():
    total = sum(i * i for i in range(50_000))
    return {
        "instance_id": INSTANCE_ID,
        "result": total,
        "message": "Обработано репликой СПП"
    }

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="error")
