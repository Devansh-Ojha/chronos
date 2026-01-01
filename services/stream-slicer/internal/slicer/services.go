package slicer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/Devansh-Ojha/chronos/stream-slicer/internal/queue"
	ffmpeg "github.com/u2takey/ffmpeg-go"
)

type SlicerConfig struct {
	StreamURL   string
	OutputDir   string
	SegmentTime int // Duration in seconds (e.g., 10)
	StreamID    string
}

// StartSlicing runs the FFmpeg process.
// Note: In a real system, we might run FFmpeg as a subprocess directly to capture
// individual segment completion events. For this MVP, we use the "segment" muxer.
func StartSlicing(cfg SlicerConfig, producer *queue.Producer) error {
	// Ensure output directory exists
	if err := os.MkdirAll(cfg.OutputDir, 0755); err != nil {
		return err
	}

	// Output pattern: /tmp/videos/stream_001_%03d.mp4
	outputPath := filepath.Join(cfg.OutputDir, fmt.Sprintf("%s_%%03d.mp4", cfg.StreamID))

	// FFmpeg arguments explanation:
	// -f segment: Enable the segment muxer
	// -segment_time: Length of each chunk
	// -reset_timestamps 1: Reset timestamps so each chunk starts at 0 (easier for ML models)
	// -c copy: NO RE-ENCODING (Crucial for low latency/CPU usage)
	err := ffmpeg.Input(cfg.StreamURL).
		Output(outputPath, ffmpeg.KwArgs{
			"f":                "segment",
			"segment_time":     cfg.SegmentTime,
			"reset_timestamps": 1,
			"c":                "copy",
			"strftime":         0,
		}).
		Run()

	if err != nil {
		return fmt.Errorf("ffmpeg process failed: %w", err)
	}

	// NOTE: In a production version, we would implement a file watcher (fsnotify)
	// here to detect when a new .mp4 file is written, and THEN trigger the Kafka event.
	// The standard ffmpeg-go wrapper blocks until the stream ends.
	// To make this "Real-Time", you would usually wrap the FFmpeg command in os.Exec
	// and watch the output folder in a separate goroutine.

	return nil
}

// Watcher simulates the file system watcher that triggers Kafka events
// Run this in a separate goroutine.
func WatchDirectory(cfg SlicerConfig, producer *queue.Producer) {
	ticker := time.NewTicker(2 * time.Second)
	processedFiles := make(map[string]bool)

	for range ticker.C {
		files, _ := filepath.Glob(filepath.Join(cfg.OutputDir, fmt.Sprintf("%s_*.mp4", cfg.StreamID)))
		for _, file := range files {
			if !processedFiles[file] {
				// We found a new chunk!
				processedFiles[file] = true

				// Publish to Kafka
				event := queue.VideoChunkEvent{
					FilePath:  file,
					StreamID:  cfg.StreamID,
					Timestamp: float64(time.Now().Unix()), // Simplified
					Duration:  float64(cfg.SegmentTime),
				}
				producer.PublishEvent(context.Background(), event)
			}
		}
	}
}
