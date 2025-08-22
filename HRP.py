import redis
import asyncio
import logging
import os
import signal
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()
Machine_Name = os.getenv("Machine_Name")
# Logging setup
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s'
)

# Configurable parameters
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", 30))  # in seconds

# Shutdown event
shutdown_event = asyncio.Event()

def handle_shutdown_signal():
    logging.info("Shutdown signal received.")
    shutdown_event.set()

async def track_hourly_Cycles():
    r = None
    while not shutdown_event.is_set():
        try:
            # Reconnect if not connected
            if r is None or not r.ping():
                r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
                logging.info("Connected to Redis.")
                prev_cycle_count = float(r.get(f"{Machine_Name}Cycle_Count") or 0.0)
                #prev_energy_value = float(r.get("Energy") or 0.0)

        except redis.RedisError as e:
            logging.error(f"Redis connection failed: {e}")
            r = None
            await asyncio.sleep(5)
            continue

        try:
            current_cycle_count = float(r.get(f"{Machine_Name}Cycle_Count") or 0.0)
            diff = max(0, current_cycle_count - prev_cycle_count)
            hour_key = f"{Machine_Name}HRP{datetime.now().hour:02d}"
            r.incrbyfloat(hour_key, diff)
            logging.info(f"{hour_key} incremented by {diff:.2f}, total now: {r.get(hour_key)}")
            prev_cycle_count = current_cycle_count

        except redis.RedisError as e:
            logging.error(f"Redis error during operation: {e}")
            r = None  # force reconnection on next loop

        except Exception as e:
            logging.error(f"Unexpected error: {e}")

        await asyncio.sleep(POLL_INTERVAL)


def main():
    # Handle SIGINT and SIGTERM for clean exit
    loop = asyncio.get_event_loop()
    loop.add_signal_handler(signal.SIGINT, handle_shutdown_signal)
    loop.add_signal_handler(signal.SIGTERM, handle_shutdown_signal)

    try:
        loop.run_until_complete(track_hourly_Cycles())
    finally:
        loop.close()
        logging.info("Event loop closed.")

if __name__ == "__main__":
    main()