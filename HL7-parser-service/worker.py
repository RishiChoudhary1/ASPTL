import json
import redis
import pymongo

# 1. Connect to Redis (Our Message Queue)
redis_client = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)

# 2. Connect to MongoDB (Our Permanent Storage)
mongo_client = pymongo.MongoClient("mongodb://localhost:27017/")
db = mongo_client["healthcare_pipeline"]   # Creates a database called 'healthcare_pipeline'
patients_collection = db["fhir_patients"]  # Creates a collection (like a table) called 'fhir_patients'

def parse_hl7_to_fhir(hl7_string):
    """Takes raw HL7 text and converts it to a structured dictionary."""
    segments = hl7_string.strip().split('\n') 
    
    patient_data = {
        "resourceType": "Patient",
        "identifier": "",
        "name": {"family": "", "given": ""},
        "gender": "",
        "birthDate": ""
    }
    
    for segment in segments:
        fields = segment.split('|')
        if fields[0] == "PID":
            # If the PID segment is missing fields, this will throw an IndexError, 
            # which is great because our try...except block will catch it!
            patient_data["identifier"] = fields[3]
            name_parts = fields[5].split('^')
            if len(name_parts) >= 2:
                patient_data["name"]["family"] = name_parts[0]
                patient_data["name"]["given"] = name_parts[1]
            patient_data["birthDate"] = fields[7]
            
            gender_code = fields[8]
            patient_data["gender"] = "male" if gender_code == "M" else "female" if gender_code == "F" else "other"

    # --- NEW: Data Validation ---
    # If we finished the loop and the identifier is still completely empty, 
    # it means we never found a valid PID segment. We must force an error.
    if not patient_data["identifier"]:
        raise ValueError("No valid Patient Data (PID segment) found in message.")

    return patient_data

if __name__ == "__main__":
    print("Worker started. Listening for messages and connecting to DB...")
    
    while True:
        queue_name, raw_message = redis_client.brpop('hl7_ingestion_queue')
        print("\nReceived new HL7 message! Transforming...")
        
        try:
            # 1. Attempt the "Happy Path" (Parse and Save)
            patient_dict = parse_hl7_to_fhir(raw_message)
            patients_collection.insert_one(patient_dict)
            
            print(json.dumps(patient_dict, indent=4, default=str)) 
            print("Successfully saved to MongoDB!")
            
        except Exception as e:
            # 2. FAULT TOLERANCE KICKS IN HERE 
            # If ANYTHING goes wrong (missing fields, bad format), it lands here instead of crashing.
            print(f"ERROR: Failed to process message. Reason: {e}")
            print("Routing corrupted message to Dead Letter Queue (DLQ)...")
            
            # Push the bad message to a completely separate Redis list for engineers to review later
            redis_client.lpush('hl7_dlq', raw_message)
            
        print("-" * 40)