package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/apm1432/worker/config"
	workertoken "github.com/apm1432/worker/token"
	"github.com/celestix/gotgproto"
	"github.com/gin-gonic/gin"
	"github.com/gotd/td/tg"
	"go.uber.org/zap"
)

func encryptTestWorkerToken(t *testing.T, secret string, p workertoken.WorkerTokenPayload) string {
	t.Helper()
	sum := sha256.Sum256([]byte(secret))
	block, err := aes.NewCipher(sum[:])
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	ct := gcm.Seal(nonce, nonce, raw, nil)
	return base64.RawURLEncoding.EncodeToString(ct)
}

func setupTestWorkerRouter(t *testing.T, secret string) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	config.C.StreamSecret = secret
	config.C.MainServerURL = "https://main.example.com"
	diagState.mu.Lock()
	diagState.lastStreamError = ""
	diagState.lastStreamErrorAt = time.Time{}
	diagState.lastStreamOKAt = time.Time{}
	diagState.recentErrors = nil
	diagState.mu.Unlock()

	r := gin.New()
	setupRoutes(r, zap.NewNop())
	return r
}

func TestWorkerDiagSecretMatchAndMismatch(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	r := setupTestWorkerRouter(t, secret)

	validTok := encryptTestWorkerToken(t, secret, workertoken.WorkerTokenPayload{
		MessageID: 1,
		ChannelID: -100123,
		UserID:    "user1",
		ApiID:     12345,
		ApiHash:   "hash",
		BotToken:  "12345:AAHtest",
		FileType:  "document",
		FileSize:  2048,
		FileName:  "lecture1.mkv",
		MimeType:  "video/x-matroska",
		ExpiresAt: time.Now().Add(1 * time.Hour),
	})

	// 1. Matching secret + valid token
	body, _ := json.Marshal(map[string]string{"test_token": validTok})
	req := httptest.NewRequest(http.MethodPost, "/diag", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Worker-Secret", secret)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp["secret_match"] != true || resp["token_decrypt_ok"] != true {
		t.Fatalf("expected secret_match=true & token_decrypt_ok=true, got %+v", resp)
	}

	// 2. Wrong secret + wrong-secret token
	wrongSecret := "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	wrongTok := encryptTestWorkerToken(t, wrongSecret, workertoken.WorkerTokenPayload{
		BotToken:  "12345:AAHtest",
		ExpiresAt: time.Now().Add(1 * time.Hour),
	})
	body2, _ := json.Marshal(map[string]string{"test_token": wrongTok})
	req2 := httptest.NewRequest(http.MethodPost, "/diag", bytes.NewReader(body2))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Worker-Secret", wrongSecret)
	w2 := httptest.NewRecorder()
	r.ServeHTTP(w2, req2)

	var resp2 map[string]any
	if err := json.Unmarshal(w2.Body.Bytes(), &resp2); err != nil {
		t.Fatal(err)
	}
	if resp2["secret_match"] != false || resp2["token_decrypt_ok"] != false {
		t.Fatalf("expected secret_match=false & token_decrypt_ok=false, got %+v", resp2)
	}
}

func TestWorkerStreamMockVideoAndErrorReporting(t *testing.T) {
	const secret = "8b785edd0d3b593983c5a12e645ae9b0d196514b58a4a1e2ac8ad35accd40452"
	r := setupTestWorkerRouter(t, secret)

	origGetBot := getBotClientFn
	origNewPipe := newStreamPipeFn
	defer func() {
		getBotClientFn = origGetBot
		newStreamPipeFn = origNewPipe
	}()

	mockVideo := bytes.Repeat([]byte("MP4DATA!"), 256) // 2048 bytes
	getBotClientFn = func(apiID int32, apiHash, botToken string) (*gotgproto.Client, error) {
		return &gotgproto.Client{}, nil
	}
	newStreamPipeFn = func(ctx context.Context, client *gotgproto.Client, loc tg.InputFileLocationClass, start, end int64, l *zap.Logger) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(mockVideo[start : end+1])), nil
	}

	tok := encryptTestWorkerToken(t, secret, workertoken.WorkerTokenPayload{
		MessageID: 42,
		ChannelID: -100999,
		UserID:    "u1",
		ApiID:     20842776,
		ApiHash:   "testhash",
		BotToken:  "123456:AAHmockbot",
		FileType:  "document",
		FileID:    9999,
		FileSize:  int64(len(mockVideo)),
		FileName:  "class_01.mkv",
		MimeType:  "video/x-matroska",
		ExpiresAt: time.Now().Add(1 * time.Hour),
	})

	// 1. Valid Range request → 206 Partial Content, normalized to video/mp4
	req := httptest.NewRequest(http.MethodGet, "/worker-stream/"+tok, nil)
	req.Header.Set("Range", "bytes=0-1023")
	req.Header.Set("Origin", "https://akshay.course0259.workers.dev")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusPartialContent {
		t.Fatalf("expected 206, got %d (%s) X-Worker-Error=%q", w.Code, w.Body.String(), w.Header().Get("X-Worker-Error"))
	}
	if w.Header().Get("Content-Type") != "video/mp4" {
		t.Fatalf("expected video/mp4 MIME normalization, got %q", w.Header().Get("Content-Type"))
	}
	if w.Body.Len() != 1024 {
		t.Fatalf("expected 1024 bytes, got %d", w.Body.Len())
	}
	if w.Header().Get("Access-Control-Allow-Origin") != "https://akshay.course0259.workers.dev" {
		t.Fatalf("expected CORS origin echo, got %q", w.Header().Get("Access-Control-Allow-Origin"))
	}

	// 2. Telegram first-chunk error → 502 Bad Gateway (NOT empty 206!) + X-Worker-Error + recorded in /diag
	newStreamPipeFn = func(ctx context.Context, client *gotgproto.Client, loc tg.InputFileLocationClass, start, end int64, l *zap.Logger) (io.ReadCloser, error) {
		return io.NopCloser(errReader{err: errors.New("FILE_REFERENCE_EXPIRED")}), nil
	}
	reqErr := httptest.NewRequest(http.MethodGet, "/worker-stream/"+tok, nil)
	reqErr.Header.Set("Range", "bytes=0-1023")
	wErr := httptest.NewRecorder()
	r.ServeHTTP(wErr, reqErr)

	if wErr.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on initial telegram chunk failure, got %d", wErr.Code)
	}
	if wErr.Header().Get("X-Worker-Error") == "" {
		t.Fatalf("expected X-Worker-Error header on 502")
	}

	// Verify /diag reports that exact error
	diagReq := httptest.NewRequest(http.MethodGet, "/diag", nil)
	diagReq.Header.Set("X-Worker-Secret", secret)
	wDiag := httptest.NewRecorder()
	r.ServeHTTP(wDiag, diagReq)
	var diagResp map[string]any
	_ = json.Unmarshal(wDiag.Body.Bytes(), &diagResp)
	lastErr, _ := diagResp["last_stream_error"].(string)
	if lastErr == "" || !bytes.Contains([]byte(lastErr), []byte("FILE_REFERENCE_EXPIRED")) {
		t.Fatalf("expected /diag last_stream_error to include FILE_REFERENCE_EXPIRED, got %q", lastErr)
	}
}

type errReader struct{ err error }

func (e errReader) Read(_ []byte) (int, error) { return 0, e.err }
