import requests
from sentence_transformers import SentenceTransformer

def search(query_text):
    print(f"Searching for- '{query_text}'")
    
    encoder = SentenceTransformer("all-MiniLM-L6-v2")
    vector = encoder.encode(query_text).tolist()
    url = "http://localhost:6333/collections/video_search/points/search"
    
    payload = {
        "vector": vector,
        "limit": 3,
        "with_payload": True
    }

    try:
        response = requests.post(url, json=payload)
        response.raise_for_status() # Check for HTTP errors
        results = response.json().get("result", [])

        if not results:
            print("   (No results found)")
            
        for hit in results:
            score = round(hit.get("score", 0), 2)
            data = hit.get("payload", {})
            
            desc = data.get("description", "Unknown")
            path = data.get("video_path", "Unknown")
            
            print(f" Match ({score}): {desc}")
            print(f"File: {path}\n")
            
    except Exception as e:
        print(f" Connection Error: {e}")
        print("Qdrant running? Docker is up?")

# personal check
if __name__ == "__main__":
    search("Find me a bird")