import redis
import logging
import asyncio
import os
import signal
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv()
Machine_Name = os.getenv("Machine_Name", "")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", 60))

# Logging setup
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

# Shutdown event
shutdown_event = asyncio.Event()

def handle_shutdown_signal():
    logging.info("Shutdown signal received.")
    shutdown_event.set()

async def calculate_oee():
    r = None

    while not shutdown_event.is_set():
        try:
            # Connect or reconnect to Redis
            if r is None or not r.ping():
                r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
                logging.info("Connected to Redis.")

        except redis.RedisError as e:
            logging.error(f"Redis connection failed: {e}")
            r = None
            await asyncio.sleep(5)
            continue

        try:
            # Fetch variables from Redis
            runtime = float(r.get(f"{Machine_Name}Run_Time") or 0)
            unsched_break = float(r.get(f"{Machine_Name}unscheduled_power_off_time") or 0)
            sched_break = float(r.get(f"{Machine_Name}scheduled_power_off_time") or 0)
            cycle_count = float(r.get(f"{Machine_Name}Cycle_Count") or 0)
            ##Fetch cycle times from Redis
            # This assumes cycle times are stored in a list with a maximum length of 10
            cycle_times = r.lrange(f"{Machine_Name}Cycle_Times", 0, -1)
            if cycle_times:
                cycle_times = list(map(float, cycle_times))
                avg_cycle_time = sum(cycle_times) / len(cycle_times)
            else:
                avg_cycle_time = 0.0

            # Store average cycle time in Redis
            r.set(f"{Machine_Name}Avg_Cycle_Time", avg_cycle_time)
            logging.info(f"Average Cycle Time updated: {avg_cycle_time:.2f} seconds")

            # Constants
            QUAL = 95.0

            # Calculations
            availability = (runtime / (runtime + unsched_break)) * 100 if (runtime + unsched_break) > 0 else 0
            utilization = (runtime / (runtime + unsched_break + sched_break)) * 100 if (runtime + unsched_break + sched_break) > 0 else 0
            productivity = ((cycle_count * (1800)) / (runtime * 60)) * 100 if runtime > 0 else 0
            oee = (availability * QUAL * productivity) / 10000

            # Store results in Redis
            r.set(f"{Machine_Name}Availability", round(availability, 2))
            r.set(f"{Machine_Name}Utilization", round(utilization, 2))
            r.set(f"{Machine_Name}Productivity", round(productivity, 2))
            r.set(f"{Machine_Name}Quality", round(QUAL, 2))
            r.set(f"{Machine_Name}OEE", round(oee, 2))

            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            logging.info(f"[{timestamp}] Availability: {availability:.2f}%, Utilization: {utilization:.2f}%, "
                         f"Productivity: {productivity:.2f}%, Quality: {QUAL:.2f}%, OEE: {oee:.2f}%")

        except redis.RedisError as e:
            logging.error(f"Redis error during operation: {e}")
            r = None

        except Exception as e:
            logging.error(f"Unexpected error in OEE calculation: {e}")

        await asyncio.sleep(POLL_INTERVAL)

def main():
    loop = asyncio.get_event_loop()
    loop.add_signal_handler(signal.SIGINT, handle_shutdown_signal)
    loop.add_signal_handler(signal.SIGTERM, handle_shutdown_signal)

    try:
        loop.run_until_complete(calculate_oee())
    finally:
        loop.close()
        logging.info("Event loop closed.")

if __name__ == "__main__":
    main()