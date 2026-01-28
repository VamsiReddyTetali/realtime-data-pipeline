import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

# Configuration
TOPIC = "user_activity"
BOOTSTRAP_SERVERS = "localhost:29092"

# Sample Data
PAGES = ["/home", "/products/1", "/products/2", "/cart", "/checkout", "/login"]
EVENT_TYPES = ["page_view", "click", "session_start", "session_end"]
USERS = [f"user_{i}" for i in range(1, 11)] 

def get_producer():
    try:
        return KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    except Exception as e:
        print(f"Error connecting to Kafka: {e}")
        return None

def generate_event(late_probability=0.05):
    user = random.choice(USERS)
    event_type = random.choice(EVENT_TYPES)
    
    # Logic to make session flows slightly more realistic
    if event_type == 'session_start':
        page = "/login"
    elif event_type == 'session_end':
        page = "/logout"
    else:
        page = random.choice(PAGES)

    current_time = datetime.now(timezone.utc)
    
    # Simulate late data: 5% chance to be 3 minutes late 
    if random.random() < late_probability:
        ts = current_time.timestamp() - 180 # 3 minutes ago
        event_time = datetime.fromtimestamp(ts, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        print(f"-> Sending LATE event for {user}")
    else:
        event_time = current_time.strftime('%Y-%m-%dT%H:%M:%SZ')

    return {
        "event_time": event_time,
        "user_id": user,
        "page_url": page,
        "event_type": event_type
    }

if __name__ == "__main__":
    print("Starting Producer...")
    producer = get_producer()
    
    if producer:
        try:
            while True:
                event = generate_event()
                producer.send(TOPIC, event)
                print(f"Sent: {event['event_type']} by {event['user_id']}")
                time.sleep(1) # 1 event per second
        except KeyboardInterrupt:
            print("Stopping producer...")
            producer.close()
    else:
        print("Failed to initialize producer. Ensure Docker is running.")