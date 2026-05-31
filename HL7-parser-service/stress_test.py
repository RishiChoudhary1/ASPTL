import random
import redis
from producer import generate_hl7_adt # Re-use the generator you already wrote!

redis_client = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)

print("Starting stress test... Generating 10,000 messages")

# A Redis pipeline allows us to batch thousands of commands and send them all at once
pipe = redis_client.pipeline()

for i in range(10000):
    # 5% chance to inject a Poison Pill to test our DLQ under extreme load
    if random.random() < 0.05: 
        pipe.lpush('hl7_ingestion_queue', f"CORRUPTED_MESSAGE_{i}|MISSING_FIELDS|CRASH_TEST")
    else:
        pipe.lpush('hl7_ingestion_queue', generate_hl7_adt())

print("Executing massive batch insert...")
pipe.execute() # Boom. All 10,000 drop into the queue instantly.
print("10,000 messages successfully queued rahhh")