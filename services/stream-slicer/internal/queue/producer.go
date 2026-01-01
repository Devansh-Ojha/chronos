package queue

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

// VideoChunkEvent is the contract between Go and Python
type VideoChunkEvent struct {
	FilePath  string  `json:"file_path"`
	StreamID  string  `json:"stream_id"`
	Timestamp float64 `json:"timestamp"` // Start time of chunk in seconds
	Duration  float64 `json:"duration"`
}

type Producer struct {
	writer *kafka.Writer
}

func NewProducer(brokers []string, topic string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    topic,
			Balancer: &kafka.LeastBytes{}, // Distribute load evenly
			// Optimization: Batch writes for high throughput
			BatchSize:    100,
			BatchTimeout: 50 * time.Millisecond,
		},
	}
}

func (p *Producer) PublishEvent(ctx context.Context, event VideoChunkEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(event.StreamID), // Ensure ordering by using StreamID as key
		Value: payload,
	}

	// Use a short timeout context to prevent blocking the stream processing
	writeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	err = p.writer.WriteMessages(writeCtx, msg)
	if err != nil {
		slog.Error("Failed to write to Kafka", "error", err, "stream_id", event.StreamID)
		return err
	}

	slog.Info("Event published", "file", event.FilePath, "timestamp", event.Timestamp)
	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
