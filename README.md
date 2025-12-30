## Chronos: Real-Time Multimodal Video Intelligence Platform
Chronos is a distributed system that enables RAG (Retrieval Augmented Generation) over live video streams. Unlike standard text-based RAG, Chronos performs real-time multimodal fusion, aligning audio transcription (Whisper) with visual context (SigLIP) to allow users to query video streams semantically while they are airing.

The Problem: LLMs cannot "watch" live video. Existing solutions either process video offline (high latency) or only process text transcripts (losing visual context). The Solution: A decoupled microservices architecture that ingests, slices, embeds, and indexes video streams with sub-5-second latency.

🏗 Architecture
The system follows a strict separation of concerns: Go for high-throughput ingestion/orchestration and Python for tensor-heavy inference.

Code snippet

graph TD
    subgraph "Ingestion Layer (Go)"
        LiveStream[RTMP/HLS Stream] -->|FFmpeg| Slicer[Stream Slicer Service]
        Slicer -->|Raw .mp4 Chunks| MinIO[Object Storage]
        Slicer -->|Metadata Event| Kafka{Kafka / Redpanda}
    end

    subgraph "Inference Layer (Python)"
        Kafka -->|Consumer Group| Worker[ML Inference Worker]
        Worker -->|Audio Track| Whisper[Whisper-v3-Turbo]
        Worker -->|Visual Track| SigLIP[SigLIP Encoder]
        Whisper & SigLIP -->|Late Fusion| Fusion[Embedding Fusion Logic]
    end

    subgraph "Storage & Retrieval"
        Fusion -->|Vector + Metadata| Qdrant[(Qdrant Vector DB)]
    end

    subgraph "Serving (Go)"
        User[Client] -->|Query| API[API Gateway]
        API -->|Hybrid Search| Qdrant
        API -->|Context + Prompt| LLM[Gemini / GPT-4]
        LLM -->|Answer| User
    end
🚀 Key Technical Features
1. Decoupled Event-Driven Pipeline
Instead of a monolithic script, Chronos uses Kafka to decouple video ingestion from processing.

Backpressure Handling: If the ML inference lags (heavy GPU load), the ingestion layer continues to slice video without blocking.

Scalability: We can spin up multiple Python ML workers to consume from the Kafka topic in parallel (consumer_groups).

2. Multimodal "Late Fusion" Strategy
We don't just store text. We implement a custom fusion technique inspired by recent research (e.g., StrumStart):

Audio Stream: Processed via Whisper-v3-Turbo for transcription and audio feature extraction.

Visual Stream: Processed via SigLIP (Sigmoid Loss for Language Image Pre-Training) to embed frames.

Fusion: Vectors are normalized and weighted dynamically based on confidence scores before being stored in Qdrant.

3. High-Performance Slicing (Go)
The stream-slicer service uses C-bindings to FFmpeg to perform zero-copy segmentation.

Latency: Slicing overhead is <100ms per 5-second chunk.

Synchronization: Uses strict timestamp alignment to ensure the audio vector aligns perfectly with the visual vector in the database.

