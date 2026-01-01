import json
import os
import time
from confluent_kafka import Consumer, KafkaError
from ultralytics import YOLO
from qdrant_client import QdrantClient
from qdrant_client.models import PointStruct, VectorParams, Distance
from sentence_transformers import SentenceTransformer

# --- CONFIGURATION ---
KAFKA_TOPIC = "video-chunks"
COLLECTION_NAME = "video_search"

def setup_qdrant():
    """Initializes the Vector Database collection"""
    print("⏳ Connecting to Qdrant...")
    client = QdrantClient("localhost", port=6333)
    
    # Check if collection exists, if not, create it
    collections = client.get_collections()
    exists = any(c.name == COLLECTION_NAME for c in collections.collections)
    
    if not exists:
        print(f"📦 Creating Qdrant collection: {COLLECTION_NAME}")
        client.create_collection(
            collection_name=COLLECTION_NAME,
            vectors_config=VectorParams(size=384, distance=Distance.COSINE),
        )
    return client

def main():
    print("🤖 ML Worker Starting...")
    
    # 1. Load AI Models
    print("🧠 Loading YOLO (Vision)...")
    yolo_model = YOLO("yolov8n.pt") 
    
    print("🧠 Loading SentenceTransformer (Text-to-Vector)...")
    # This model turns text like "A bird" into 384 numbers
    vector_model = SentenceTransformer('all-MiniLM-L6-v2')
    
    # 2. Connect to DB
    qdrant = setup_qdrant()

    # 3. Connect to Kafka
    conf = {
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'chronos-ml-workers',
        'auto.offset.reset': 'earliest'
    }
    consumer = Consumer(conf)
    consumer.subscribe([KAFKA_TOPIC])
    
    print("✅ System Ready. Waiting for video chunks...")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None: continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(msg.error())
                continue

            try:
                msg_value = msg.value().decode('utf-8')
                data = json.loads(msg_value)
                
                # Use 'file_path' because that is what Go sends
                file_path = data.get('file_path') 
                stream_id = data.get('stream_id')
                
                if not file_path: continue

                # FIX: Look in sibling directory
                full_path = os.path.join("../stream-slicer", file_path)

                if os.path.exists(full_path):
                    # A. DETECT OBJECTS (Use stream=True to fix RAM warning)
                    results = yolo_model(full_path, stream=True, verbose=False)
                    detected = set()
                    
                    for r in results:
                        for box in r.boxes:
                            cls_id = int(box.cls[0])
                            detected.add(yolo_model.names[cls_id])
                    
                    detected_list = list(detected)
                    
                    if not detected_list:
                        print(f"⚪️ No objects found in {file_path}")
                        continue

                    # B. CREATE DESCRIPTION & VECTOR
                    description = f"A video clip containing: {', '.join(detected_list)}"
                    
                    # Convert text -> numbers
                    vector = vector_model.encode(description).tolist()

                    # C. SAVE TO DATABASE
                    print(f"💾 INDEXING: {description}")
                    
                    qdrant.upsert(
                        collection_name=COLLECTION_NAME,
                        points=[
                            PointStruct(
                                id=int(time.time() * 1000), # Simple unique ID
                                vector=vector,
                                payload={
                                    "stream_id": stream_id,
                                    "video_path": full_path,
                                    "objects": detected_list,
                                    "description": description
                                }
                            )
                        ]
                    )
                else:
                    print(f"⚠️ File missing: {full_path}")

            except Exception as e:
                print(f"❌ Error: {e}")

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    main()