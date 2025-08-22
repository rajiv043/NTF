import os
import json
import asyncio
import http.client
import redis
from datetime import datetime
from dotenv import load_dotenv #type:ignore
load_dotenv()
# Config"PS5")
MACHINE_NAME = os.getenv("MACHINE_NAME", "PS5")
SUB_MACHINE_NAME = os.getenv("SUB_MACHINE_NAME", "").strip()
PRIMARY_VM_IP = os.getenv("VM_IP")  # Main VM IP from .env
FALLBACK_VM_IP = os.getenv("FALLBACK_VM_IP")  # Fallback/default VM IP
HTTP_PORT = 3030
REDIS_HOST = 'localhost'
REDIS_PORT = 6379
REDIS_KEY = "Production_Break"
POLL_INTERVAL = 60  # seconds

# Initialize Redis
redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

def fetch_production_break_data(vm_ip):
    conn = http.client.HTTPConnection(vm_ip, HTTP_PORT, timeout=10)
    endpoint = "/api/v1/gateway/gateway/timeLine"
    payload = json.dumps({"machineName": MACHINE_NAME})
    headers = {"Content-Type": "application/json"}

    try:
        conn.request("POST", endpoint, body=payload, headers=headers)
        response = conn.getresponse()
        if response.status != 200:
            print(f"[{datetime.now()}] HTTP error: {response.status}")
            return None

        data = json.loads(response.read().decode())
        if not data.get("success") or not isinstance(data.get("data"), list):
            print(f"[{datetime.now()}] Invalid response format.")
            return None

        break_interval = []
        for entry in data["data"]:
            sub_machine = entry.get("subMachine", "").strip()
            if not sub_machine or (SUB_MACHINE_NAME and sub_machine == SUB_MACHINE_NAME):
                break_interval.append({
                    "start": entry.get("startTime"),
                    "end": entry.get("endTime")
                })

        return break_interval

    except Exception as e:
        print(f"[{datetime.now()}] Error fetching data: {e}")
        return None
    finally:
        conn.close()

def store_to_redis(key, value):
    try:
        redis_client.set(key, json.dumps(value))
        print(f"[{datetime.now()}] Stored {len(value)} entries in Redis key '{key}'")
    except Exception as e:
        print(f"[{datetime.now()}] Redis error: {e}")

async def run_loop():
    while True:
        break_data = await asyncio.to_thread(fetch_production_break_data, PRIMARY_VM_IP)
        # If failed, try fallback
        if break_data is None:
            print(f"[{datetime.now()}] Trying fallback VM IP: {FALLBACK_VM_IP}")
            break_data = await asyncio.to_thread(fetch_production_break_data, FALLBACK_VM_IP)

        if break_data is not None:
            await asyncio.to_thread(store_to_redis, REDIS_KEY, break_data)
        await asyncio.sleep(POLL_INTERVAL)

if __name__ == "__main__":
    try:
        asyncio.run(run_loop())
    except KeyboardInterrupt:
        print(f"[{datetime.now()}] Script stopped by user.")