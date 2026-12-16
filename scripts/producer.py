
import pandas as pd
import json
import time
from kafka import KafkaProducer

# --- Config ---
KAFKA_BROKER = 'localhost:9092'
TOPIC = 'raw_records'
PARQUET_FILE = '../yellow_tripdata_2023-12.parquet'
SLEEP_INTERVAL = 0.05  # seconds between messages

# --- Load data ---
df = pd.read_parquet(PARQUET_FILE, columns=[
    'passenger_count',
    'trip_distance',
    'fare_amount',
    'total_amount',
    'tpep_pickup_datetime',
    'tpep_dropoff_datetime',
    'PULocationID',
    'DOLocationID'
])

# --- Convert datetimes to string so JSON can serialize them ---
df['tpep_pickup_datetime'] = df['tpep_pickup_datetime'].astype(str)
df['tpep_dropoff_datetime'] = df['tpep_dropoff_datetime'].astype(str)

# --- Replace NaN with None so JSON handles them as null ---
df = df.where(pd.notnull(df), None)

# --- Producer setup ---
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print(f"Sending {len(df)} records to topic '{TOPIC}'...")

for i, (_, row) in enumerate(df.iterrows()):
    producer.send(TOPIC, row.to_dict())

    if i % 1000 == 0:
        print(f"Sent {i} records...")
        producer.flush()  # make sure buffer is cleared every 1000 rows

    time.sleep(SLEEP_INTERVAL)

producer.flush()
print("Done.")
