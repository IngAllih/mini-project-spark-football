# Part 3 — Real-Time Stream Simulation
import os, time, json
import pandas as pd
from confluent_kafka import Producer

BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "soccer-matches"
DATA_PATH = 'outputs/prepared/prepared_matches.parquet'

producer = Producer({"bootstrap.servers": BOOTSTRAP})

def stream_data():
    # Load the prepared data
    df = pd.read_parquet(DATA_PATH)

    df.head(5)
    print(f"Starting stream to topic: {KAFKA_TOPIC}...")

    # Iterate and Send
    for index, row in df.iterrows():
        # Create the message payload
        payload = {
            'date': str(row['date']),
            'season': row['season'],
            'home_team': row['home_team'],
            'away_team': row['away_team'],
            'home_goals': int(row['home_goals']),
            'away_goals': int(row['away_goals'])
        }
        
        # Send to Kafka
        producer.produce(KAFKA_TOPIC, value=json.dumps(payload).encode("utf-8"))
        print(f"Sent: {payload['home_team']} vs {payload['away_team']}")
        
        time.sleep(1)

if __name__ == "__main__":
    try:
        stream_data()
    except KeyboardInterrupt:
        print("Stream stopped by user.")
    finally:
        producer.flush()
        producer.close()