import subprocess
import sys
import time
import uuid
import psutil
import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI()

replicas = {}

class StartConfig(BaseModel):
    script_path: str = "payload.py"
    port: int
    env_mode: str = "prod"

@app.post("/replicas/start")
def start_replica(config: StartConfig):
    replica_id = f"spp-{uuid.uuid4().hex[:6]}"
    try:
        proc = subprocess.Popen(
            [sys.executable, config.script_path, replica_id, str(config.port)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL
        )
        time.sleep(0.3)
        if proc.poll() is not None:
            raise Exception("Процесс завершился сразу после запуска")

        replicas[replica_id] = {
            "process": proc,
            "pid": proc.pid,
            "port": config.port,
            "start_time": time.time(),
            "config": config.dict()
        }
        return {"status": "started", "replica_id": replica_id, "port": config.port}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/replicas/stop/{replica_id}")
def stop_replica(replica_id: str):
    info = replicas.pop(replica_id, None)
    if not info:
        raise HTTPException(status_code=404, detail="Реплика не найдена")
    
    proc = info["process"]
    if proc.poll() is None:
        proc.terminate()
        proc.wait(timeout=3)
    return {"status": "stopped", "replica_id": replica_id}

@app.get("/replicas")
def list_replicas():
    alive = []
    dead_ids = []
    for r_id, info in replicas.items():
        if info["process"].poll() is None and psutil.pid_exists(info["pid"]):
            alive.append({
                "replica_id": r_id,
                "port": info["port"],
                "pid": info["pid"],
                "uptime_sec": round(time.time() - info["start_time"], 1)
            })
        else:
            dead_ids.append(r_id)

    for d_id in dead_ids:
        del replicas[d_id]

    return {"replicas": alive}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=9000, log_level="error")
