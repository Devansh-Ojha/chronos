package main

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Devansh-Ojha/chronos/stream-slicer/internal/queue"
	"github.com/Devansh-Ojha/chronos/stream-slicer/internal/slicer"
)

func main() {

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	kafkaBrokers := []string{"localhost:9092"}
	topic := "video-chunks"
	streamURL := "http://commondatastorage.googleapis.com/gtv-videos-bucket/sample/BigBuckBunny.mp4"
	outputDir := "./temp_video_storage"

	producer := queue.NewProducer(kafkaBrokers, topic)
	defer producer.Close()

	slog.Info("Starting Chronos Stream Slicer", "stream", streamURL)

	config := slicer.SlicerConfig{
		StreamURL:   streamURL,
		OutputDir:   outputDir,
		SegmentTime: 5, // 5 second chunks
		StreamID:    "stream_01",
	}

	go slicer.WatchDirectory(config, producer)

	go func() {
		if err := slicer.StartSlicing(config, producer); err != nil {
			slog.Error("Slicing stopped", "error", err)
			os.Exit(1)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	slog.Info("Shutting down...")
}
