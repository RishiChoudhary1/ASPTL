import time
import random
import redis
from datetime import datetime
from faker import Faker

fake = Faker()

# 1. Connect to our Docker Redis container
# We use db=0 (the default database) and decode_responses=True so we get normal strings back, not raw bytes.
redis_client = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)

def generate_hl7_adt():
    """Generates a mock HL7 v2 ADT^A01 message."""
    first_name = fake.first_name()
    last_name = fake.last_name()
    patient_id = random.randint(10000, 99999)
    dob = fake.date_of_birth(minimum_age=18, maximum_age=90).strftime("%Y%m%d")
    gender = random.choice(["M", "F", "O"])
    timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
    message_control_id = random.randint(100000, 999999)

    msh_segment = f"MSH|^~\\&|EPIC|GENERAL_HOSPITAL|INTEGRATION_ENGINE|CLOUD|{timestamp}||ADT^A01|{message_control_id}|P|2.4"
    pid_segment = f"PID|1|{patient_id}|{patient_id}||{last_name}^{first_name}||{dob}|{gender}|||{fake.street_address()}^^{fake.city()}^{fake.state_abbr()}^{fake.zipcode()}"

    return f"{msh_segment}\n{pid_segment}"

if __name__ == "__main__":
    print("Hospital Simulator Connected to Redis Broker...")
    print("Sending 5 messages into the queue:\n")
    
    for i in range(5):
        msg = generate_hl7_adt()
        redis_client.lpush('hl7_ingestion_queue', msg)
        print(f"Message {i+1} queued successfully.")
        time.sleep(1)
        
    # --- NEW CODE: Inject a "Poison Pill" ---
    print("\nInjecting a corrupted message to test fault tolerance...")
    redis_client.lpush('hl7_ingestion_queue', "CORRUPTED_MESSAGE|MISSING_ALL_REQUIRED_FIELDS|CRASH_THE_SYSTEM")
    print("Corrupted message queued.")