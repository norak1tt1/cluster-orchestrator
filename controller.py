import asyncio
import time
import httpx
import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Cluster Controller (СК)")

state = {
    "desired_replicas": 2,
    "nodes": {},
    "rr_index": 0,
    "next_port": 8001
}

SPP_CONFIG = {
    "script_path": "payload.py",
    "env_mode": "production"
}

class NodeRegister(BaseModel):
    name: str
    url: str

class ScaleRequest(BaseModel):
    replicas: int

async def reconcile_loop():
    async with httpx.AsyncClient(timeout=2.0) as client:
        while True:
            total_alive_replicas = 0
            online_nodes = []

            for name, node in state["nodes"].items():
                try:
                    resp = await client.get(f"{node['url']}/replicas")
                    resp.raise_for_status()
                    reps = resp.json().get("replicas", [])
                    node["status"] = "online"
                    node["replicas"] = reps
                    total_alive_replicas += len(reps)
                    online_nodes.append(name)
                except Exception:
                    node["status"] = "offline"
                    node["replicas"] = []

            if online_nodes:
                desired = state["desired_replicas"]

                while total_alive_replicas < desired:
                    target_node_name = min(online_nodes, key=lambda n: len(state["nodes"][n]["replicas"]))
                    target_node = state["nodes"][target_node_name]
                    
                    port = state["next_port"]
                    state["next_port"] += 1
                    if state["next_port"] > 8900:
                        state["next_port"] = 8001

                    payload = {**SPP_CONFIG, "port": port}
                    try:
                        res = await client.post(f"{target_node['url']}/replicas/start", json=payload)
                        if res.status_code == 200:
                            new_rep = res.json()
                            target_node["replicas"].append({
                                "replica_id": new_rep["replica_id"],
                                "port": port,
                                "uptime_sec": 0.1
                            })
                            total_alive_replicas += 1
                    except Exception:
                        break

                while total_alive_replicas > desired:
                    target_node_name = max(online_nodes, key=lambda n: len(state["nodes"][n]["replicas"]))
                    target_node = state["nodes"][target_node_name]
                    if not target_node["replicas"]:
                        break
                    
                    victim = target_node["replicas"].pop()
                    try:
                        await client.post(f"{target_node['url']}/replicas/stop/{victim['replica_id']}")
                        total_alive_replicas -= 1
                    except Exception:
                        break

            await asyncio.sleep(3)

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(reconcile_loop())

@app.get("/status")
def get_cluster_status():
    all_replicas = []
    for node_name, node_data in state["nodes"].items():
        host_ip = node_data["url"].replace("http://", "").split(":")[0]
        for r in node_data["replicas"]:
            all_replicas.append({
                "replica_id": r["replica_id"],
                "node": node_name,
                "address": f"{host_ip}:{r['port']}",
                "uptime_sec": r["uptime_sec"],
                "status": "running"
            })

    return {
        "desired_replicas": state["desired_replicas"],
        "active_replicas_count": len(all_replicas),
        "nodes": {
            k: {"status": v["status"], "url": v["url"], "replicas_count": len(v["replicas"])}
            for k, v in state["nodes"].items()
        },
        "replicas": all_replicas
    }

@app.post("/nodes")
def register_node(node: NodeRegister):
    state["nodes"][node.name] = {
        "url": node.url.rstrip("/"),
        "status": "unknown",
        "replicas": []
    }
    return {"message": f"Нода {node.name} добавлена в кластер"}

@app.post("/scale")
def scale_cluster(req: ScaleRequest):
    if req.replicas < 0:
        raise HTTPException(status_code=400, detail="Количество реплик не может быть отрицательным")
    state["desired_replicas"] = req.replicas
    return {"message": f"Целевое количество реплик изменено на {req.replicas}"}

@app.get("/proxy/work")
async def proxy_to_spp():
    endpoints = []
    for node_data in state["nodes"].values():
        if node_data["status"] == "online":
            host_ip = node_data["url"].replace("http://", "").split(":")[0]
            for r in node_data["replicas"]:
                endpoints.append(f"http://{host_ip}:{r['port']}/work")

    if not endpoints:
        raise HTTPException(status_code=503, detail="Нет доступных реплик СПП")

    target_url = endpoints[state["rr_index"] % len(endpoints)]
    state["rr_index"] += 1

    async with httpx.AsyncClient(timeout=2.0) as client:
        resp = await client.get(target_url)
        return resp.json()

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080)
