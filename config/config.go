package config

import (
	"log"
	"path/filepath"
	"strings"

	"github.com/joho/godotenv"
	"github.com/kelseyhightower/envconfig"
)

var C = &Config{}

type Config struct {
	// Server
	Port int  `envconfig:"PORT" default:"8080"`
	Dev  bool `envconfig:"DEV"  default:"false"`

	// Must match main server's STREAM_SECRET — used to decrypt incoming tokens
	StreamSecret string `envconfig:"STREAM_SECRET" required:"true"`

	// Main server URL — worker startup ला इथे ping/register करतो
	MainServerURL string `envconfig:"MAIN_SERVER_URL" required:"true"`

	// Stream tuning (optional — tuned defaults for smooth 2x playback)
	StreamConcurrency int `envconfig:"STREAM_CONCURRENCY"   default:"8"`
	StreamBufferCount int `envconfig:"STREAM_BUFFER_COUNT"  default:"32"`
	StreamBlockSizeKB int `envconfig:"STREAM_BLOCK_SIZE_KB" default:"0"` // 0 = auto (up to 1024KB); or set 64/128/256/512/1024
	StreamTimeoutSec  int `envconfig:"STREAM_TIMEOUT_SEC"   default:"20"`
	StreamMaxRetries  int `envconfig:"STREAM_MAX_RETRIES"   default:"3"`
}

func Load() {
	_ = godotenv.Load(filepath.Clean("worker.env"))

	if err := envconfig.Process("", C); err != nil {
		log.Fatalf("[config] env parse failed: %v", err)
	}

	validate()
}

// NormalizeBlockSizeKB snaps any user-configured KB value to a Telegram-valid
// UploadGetFile limit (64, 128, 256, 512, or 1024 KB) so LIMIT_INVALID never occurs.
// Returns 0 when auto mode is requested (kb <= 0).
func NormalizeBlockSizeKB(kb int) int {
	if kb <= 0 {
		return 0
	}
	switch {
	case kb <= 64:
		return 64
	case kb <= 128:
		return 128
	case kb <= 256:
		return 256
	case kb <= 512:
		return 512
	default:
		return 1024
	}
}

func validate() {
	C.StreamSecret = strings.TrimSpace(C.StreamSecret)
	C.MainServerURL = strings.TrimRight(strings.TrimSpace(C.MainServerURL), "/")
	if C.StreamConcurrency <= 0 {
		C.StreamConcurrency = 8
	}
	if C.StreamConcurrency > 16 {
		C.StreamConcurrency = 16
	}
	if C.StreamBufferCount <= 0 {
		C.StreamBufferCount = 32
	}
	C.StreamBlockSizeKB = NormalizeBlockSizeKB(C.StreamBlockSizeKB)
	if C.StreamTimeoutSec <= 0 {
		C.StreamTimeoutSec = 20
	}
	if C.StreamMaxRetries <= 0 {
		C.StreamMaxRetries = 3
	}
}
