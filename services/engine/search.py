from qdrant_client import QdrantClient
from sentence_transformers import SentenceTransformer

def search(query_text):
    print(f"🔎 Searching for: '{query_text}'")
    
    # 1. Connect
    client = QdrantClient("localhost", port=6333)
    model = SentenceTransformer("all-MiniLM-L6-v2")

    # 2. Convert text to vector
    vector = model.encode(query_text).tolist()

    # 3. Search DB
    hits = client.search(
        collection_name="video_search",
        query_vector=vector,
        limit=3
    )

    # 4. Print Results
    for hit in hits:
        score = round(hit.score, 2)
        desc = hit.payload.get("description", "Unknown")
        path = hit.payload.get("video_path", "Unknown")
        print(f"   -> Match ({score}): {desc}")
        print(f"      File: {path}\n")

if __name__ == "__main__":
    # You can change this query to anything!
    search("Find me a bird")