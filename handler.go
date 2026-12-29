package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apm1432/worker/botpool"
	"github.com/apm1432/worker/config"
	"github.com/apm1432/worker/stream"
	workertoken "github.com/apm1432/worker/token"
	"github.com/gin-gonic/gin"
	"github.com/gotd/td/tg"
	range_parser "github.com/quantumsheep/range-parser"
	"go.uber.org/zap"
)

const workerVersion = "v6"

var log *zap.Logger

// deadStreamKeys — heartbeat ne invalid detect kela ki streamKey ithe store hoto.
// handleWorkerStream pratyek nava connection la ithe check karto — turant reject.
// 10 minute nantar auto-cleanup.
var deadStreamKeys sync.Map // streamKey (string) → struct{}

// Overridable hooks for mock-data end-to-end tests.
var (
	getBotClientFn  = botpool.Get
	newStreamPipeFn = stream.NewStreamPipe
)

// ── Worker Diagnostics State (in-memory ring buffer) ──────────────────────────

type workerErrorEntry struct {
	Time  string `json:"time"`
	Stage string `json:"stage"`
	Error string `json:"error"`
}

var diagState struct {
	mu                sync.RWMutex
	lastStreamError   string
	lastStreamErrorAt time.Time
	lastStreamOKAt    time.Time
	recentErrors      []workerErrorEntry
}

func recordWorkerError(stage, msg string) {
	if msg == "" {
		return
	}
	now := time.Now().UTC()
	diagState.mu.Lock()
	diagState.lastStreamError = fmt.Sprintf("[%s] %s", stage, msg)
	diagState.lastStreamErrorAt = now
	diagState.recentErrors = append(diagState.recentErrors, workerErrorEntry{
		Time:  now.Format(time.RFC3339),
		Stage: stage,
		Error: msg,
	})
	if len(diagState.recentErrors) > 10 {
		diagState.recentErrors = diagState.recentErrors[len(diagState.recentErrors)-10:]
	}
	diagState.mu.Unlock()
}

func recordWorkerSuccess() {
	diagState.mu.Lock()
	diagState.lastStreamOKAt = time.Now().UTC()
	diagState.mu.Unlock()
}

func secretFingerprint(secret string) string {
	s := strings.TrimSpace(secret)
	if s == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:4]) // 8 hex chars — safe non-reversible fingerprint
}

func setupRoutes(r *gin.Engine, l *zap.Logger) {
	log = l.Named("handler")
	r.GET("/", handleRoot)
	r.GET("/ping", handlePing)
	r.GET("/diag", handleDiag)
	r.POST("/diag", handleDiag)
	r.GET("/worker-stream/:workerToken", handleWorkerStream)
	r.HEAD("/worker-stream/:workerToken", handleWorkerStream)
	r.OPTIONS("/worker-stream/:workerToken", handleWorkerStreamOptions)
}

// GET / — browser ne worker URL directly open kela tar main server la redirect
func handleRoot(c *gin.Context) {
	http.Redirect(c.Writer, c.Request, config.C.MainServerURL, http.StatusFound)
}

// GET /ping — main server health check करतो हे endpoint.
// Optional ?hold=6 (1..10s) gently keeps the connection open on the page for 6-7s
// so keep-alive pings aren't instant hit-and-return bursts.
func handlePing(c *gin.Context) {
	if holdStr := strings.TrimSpace(c.Query("hold")); holdStr != "" {
		if sec, err := strconv.Atoi(holdStr); err == nil && sec > 0 {
			if sec > 10 {
				sec = 10
			}
			select {
			case <-time.After(time.Duration(sec) * time.Second):
			case <-c.Request.Context().Done():
				return
			}
		}
	}
	c.JSON(http.StatusOK, gin.H{
		"ok":          true,
		"mode":        "worker",
		"version":     workerVersion,
		"time":        time.Now().UTC().Format(time.RFC3339),
		"cached_bots": botpool.Count(),
	})
}

// GET/POST /diag — main server admin panel diagnostic probe.
// Checks STREAM_SECRET match (constant-time), optional encrypted test_token decryption,
// and reports recent stream errors so the Admin Panel can display exact causes.
func handleDiag(c *gin.Context) {
	providedSecret := strings.TrimSpace(c.GetHeader("X-Worker-Secret"))
	expectedSecret := strings.TrimSpace(config.C.StreamSecret)
	secretMatch := expectedSecret != "" &&
		subtle.ConstantTimeCompare([]byte(providedSecret), []byte(expectedSecret)) == 1

	var testToken string
	if c.Request.Method == http.MethodPost {
		var body struct {
			TestToken string `json:"test_token"`
		}
		if err := c.ShouldBindJSON(&body); err == nil {
			testToken = strings.TrimSpace(body.TestToken)
		}
	}
	if testToken == "" {
		testToken = strings.TrimSpace(c.Query("test_token"))
	}

	tokenChecked := false
	tokenOK := false
	tokenErr := ""
	if testToken != "" {
		tokenChecked = true
		if _, err := workertoken.Verify(testToken); err != nil {
			tokenOK = false
			tokenErr = err.Error()
		} else {
			tokenOK = true
		}
	}

	diagState.mu.RLock()
	lastErr := diagState.lastStreamError
	lastErrAt := ""
	if !diagState.lastStreamErrorAt.IsZero() {
		lastErrAt = diagState.lastStreamErrorAt.Format(time.RFC3339)
	}
	lastOKAt := ""
	if !diagState.lastStreamOKAt.IsZero() {
		lastOKAt = diagState.lastStreamOKAt.Format(time.RFC3339)
	}
	var recent []workerErrorEntry
	if secretMatch && len(diagState.recentErrors) > 0 {
		recent = make([]workerErrorEntry, len(diagState.recentErrors))
		copy(recent, diagState.recentErrors)
	}
	diagState.mu.RUnlock()

	resp := gin.H{
		"ok":                   true,
		"mode":                 "worker",
		"version":              workerVersion,
		"secret_match":         secretMatch,
		"secret_fingerprint":   secretFingerprint(expectedSecret),
		"token_checked":        tokenChecked,
		"token_decrypt_ok":     tokenOK,
		"token_error":          tokenErr,
		"cached_bots":          botpool.Count(),
		"uptime_sec":           int64(time.Since(startTime).Seconds()),
		"last_stream_error":    lastErr,
		"last_stream_error_at": lastErrAt,
		"last_stream_ok_at":    lastOKAt,
		"stream_concurrency":   config.C.StreamConcurrency,
		"stream_buffer_count":  config.C.StreamBufferCount,
		"stream_block_size_kb": config.C.StreamBlockSizeKB,
	}
	if secretMatch {
		resp["main_server_url"] = config.C.MainServerURL
		resp["recent_errors"] = recent
	}
	c.JSON(http.StatusOK, resp)
}

func setCORSHeaders(c *gin.Context) {
	origin := c.GetHeader("Origin")
	if origin != "" {
		c.Header("Access-Control-Allow-Origin", origin)
		c.Header("Vary", "Origin")
	} else {
		c.Header("Access-Control-Allow-Origin", "*")
	}
	c.Header("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
	c.Header("Access-Control-Allow-Headers", "Range, Origin, Accept")
	c.Header("Access-Control-Expose-Headers", "Content-Range, Content-Length, Accept-Ranges, X-Worker-Error")
}

func handleWorkerStreamOptions(c *gin.Context) {
	setCORSHeaders(c)
	c.Status(http.StatusNoContent)
}

func startStreamHeartbeat(ctx context.Context, cancel context.CancelFunc, userID, streamKey string) {
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		client := &http.Client{Timeout: 8 * time.Second}
		checkURL := config.C.MainServerURL + "/api/worker/stream-check"
		consecutiveNetErrs := 0

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				active, err := checkStreamActive(client, checkURL, userID, streamKey)
				if err != nil {
					consecutiveNetErrs++
					log.Warn("stream-check network/status error",
						zap.String("user_id", userID),
						zap.Int("consecutive_errs", consecutiveNetErrs),
						zap.Error(err),
					)
					// Tolerate transient network blips; only cancel after 3 consecutive errors
					// and do NOT poison deadStreamKeys on network errors.
					if consecutiveNetErrs >= 3 {
						recordWorkerError("heartbeat", fmt.Sprintf("stream-check failed 3x: %v (check MAIN_SERVER_URL & STREAM_SECRET)", err))
						cancel()
						return
					}
					continue
				}
				consecutiveNetErrs = 0
				if !active {
					log.Info("killing stream — heartbeat inactive (replaced by newer stream)",
						zap.String("user_id", userID),
					)
					deadStreamKeys.Store(streamKey, struct{}{})
					go func(sk string) {
						time.Sleep(10 * time.Minute)
						deadStreamKeys.Delete(sk)
					}(streamKey)
					cancel()
					return
				}
			}
		}
	}()
}

// checkStreamActive calls main server's /api/worker/stream-check endpoint.
// Returns (true, nil) if stream is still the latest active one for the user.
// Returns (false, nil) if main server responded but stream is no longer active.
// Returns (false, err) on network/parse error.
func checkStreamActive(client *http.Client, checkURL, userID, streamKey string) (bool, error) {
	req, err := http.NewRequest(http.MethodGet, checkURL, nil)
	if err != nil {
		return false, fmt.Errorf("build request: %w", err)
	}

	q := req.URL.Query()
	q.Set("uid", userID)
	q.Set("key", streamKey)
	req.URL.RawQuery = q.Encode()
	req.Header.Set("X-Worker-Secret", config.C.StreamSecret)

	resp, err := client.Do(req)
	if err != nil {
		return false, fmt.Errorf("http: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("status %d", resp.StatusCode)
	}

	var body struct {
		Active bool `json:"active"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return false, fmt.Errorf("decode: %w", err)
	}

	return body.Active, nil
}

// GET /worker-stream/:workerToken
func handleWorkerStream(c *gin.Context) {
	w := c.Writer
	r := c.Request
	setCORSHeaders(c)

	// 1. Token verify — सगळी info token मध्येच आहे
	verified, err := workertoken.Verify(c.Param("workerToken"))
	if err != nil {
		log.Warn("worker token verify failed — check STREAM_SECRET match with main server", zap.Error(err))
		switch err {
		case workertoken.ErrTokenExpired:
			recordWorkerError("token", "worker stream token expired")
			c.Header("X-Worker-Error", "worker token expired")
			http.Error(w, "worker stream token expired", http.StatusForbidden)
		case workertoken.ErrWrongType:
			recordWorkerError("token", "invalid token type (empty BotToken)")
			c.Header("X-Worker-Error", "invalid token type (empty BotToken)")
			http.Error(w, "invalid token type for worker endpoint", http.StatusForbidden)
		default:
			recordWorkerError("token", "STREAM_SECRET mismatch — cannot decrypt worker token")
			c.Header("X-Worker-Error", "invalid worker token (STREAM_SECRET mismatch)")
			http.Error(w, "invalid worker stream token", http.StatusForbidden)
		}
		return
	}

	// 2. Direct browser navigation block
	if r.Header.Get("Sec-Fetch-Dest") == "document" {
		c.Header("X-Worker-Error", "direct navigation blocked (Sec-Fetch-Dest=document)")
		http.Error(w, "Direct stream access is not allowed.", http.StatusForbidden)
		return
	}

	// 2b. Range header mandatory — browser player always sends Range.
	// curl/wget/IDM without Range = full-file single-request download → block.
	// HEAD requests (metadata probe) are allowed without Range.
	if r.Header.Get("Range") == "" && r.Method != http.MethodHead {
		recordWorkerError("range", "missing Range header on GET request")
		c.Header("X-Worker-Error", "Range header required for streaming")
		http.Error(w, "Range header required for streaming.", http.StatusBadRequest)
		return
	}

	// 2c. Sec-Fetch-Dest check — allow browsers/WebViews/Safari that omit Sec-Fetch-Dest (""),
	// while still blocking direct navigation ("document", "iframe", "object", etc.).
	secFetchDest := r.Header.Get("Sec-Fetch-Dest")
	if r.Method != http.MethodHead && secFetchDest != "" {
		allowedDest := map[string]bool{"video": true, "audio": true, "empty": true, "image": true}
		if !allowedDest[secFetchDest] {
			recordWorkerError("headers", "blocked Sec-Fetch-Dest="+secFetchDest)
			c.Header("X-Worker-Error", "blocked Sec-Fetch-Dest="+secFetchDest)
			http.Error(w, "Direct stream access is not allowed.", http.StatusForbidden)
			return
		}
	}

	// 2d. Dead stream check — heartbeat ne invalid mark kela ka?
	if _, isDead := deadStreamKeys.Load(verified.StreamKey); isDead {
		c.Header("X-Worker-Error", "stream session replaced by newer tab")
		http.Error(w, "Stream session replaced. Please reload the player.", http.StatusGone)
		return
	}

	// 3. Cancellable context — heartbeat goroutine याच ctx ला cancel करतो
	// जेणेकरून user ने नवीन stream सुरू केल्यावर हा stream instant बंद होईल.
	streamCtx, streamCancel := context.WithCancel(r.Context())
	defer streamCancel()

	// 4. Heartbeat goroutine — दर 5s ला main server ला check करतो.
	if verified.StreamKey != "" && config.C.MainServerURL != "" && r.Method != http.MethodHead {
		startStreamHeartbeat(streamCtx, streamCancel, verified.UserID, verified.StreamKey)
	}

	// 5. Bot client — token मधील credentials वापरून (pool मधून cached/new)
	botClient, err := getBotClientFn(verified.ApiID, verified.ApiHash, verified.BotToken)
	if err != nil {
		log.Error("bot client unavailable", zap.Error(err))
		recordWorkerError("botpool", "Telegram bot client failed: "+err.Error())
		c.Header("X-Worker-Error", "bot client unavailable: "+err.Error())
		http.Error(w, "bot client unavailable: "+err.Error(), http.StatusServiceUnavailable)
		return
	}

	if botClient != nil && botClient.Self != nil {
		log.Sugar().Debugf("worker-stream: msg=%d chan=%d bot=@%s",
			verified.MessageID, verified.ChannelID, botClient.Self.Username)
	}

	// 6. File location — token मधूनच build करतो (Telegram query नाही!)
	location, isPhoto := buildLocation(verified)

	// 7. Photo (FileSize == 0)
	if isPhoto {
		data, err := downloadPhoto(c, botClient.API(), location)
		if err != nil {
			log.Error("photo download failed", zap.Error(err))
			recordWorkerError("photo", err.Error())
			c.Header("X-Worker-Error", "photo download failed: "+err.Error())
			http.Error(w, "failed to load photo: "+err.Error(), http.StatusInternalServerError)
			return
		}
		setContentDisposition(c, verified.FileName)
		c.Header("Content-Length", strconv.Itoa(len(data)))
		setAntiDownloadHeaders(c)
		if r.Method != "HEAD" {
			c.Data(http.StatusOK, verified.MimeType, data)
		}
		recordWorkerSuccess()
		return
	}

	// 8. Range-aware streaming — Range header already validated above (mandatory).
	c.Header("Accept-Ranges", "bytes")
	var start, end int64
	rangeHeader := r.Header.Get("Range")

	mimeType := normalizeWorkerMime(verified.MimeType, verified.FileName)

	if rangeHeader == "" {
		if r.Method == http.MethodHead {
			c.Header("Content-Type", mimeType)
			c.Header("Content-Length", strconv.FormatInt(verified.FileSize, 10))
			setContentDisposition(c, verified.FileName)
			setAntiDownloadHeaders(c)
			w.WriteHeader(http.StatusOK)
			return
		}
		c.Header("X-Worker-Error", "Range header required for streaming")
		http.Error(w, "Range header required for streaming.", http.StatusBadRequest)
		return
	}

	ranges, err := range_parser.Parse(verified.FileSize, rangeHeader)
	if err != nil {
		recordWorkerError("range", "invalid range "+rangeHeader+": "+err.Error())
		c.Header("X-Worker-Error", "invalid Range header: "+err.Error())
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	start = ranges[0].Start
	end = ranges[0].End
	contentLength := end - start + 1

	if r.Method == http.MethodHead {
		c.Header("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, verified.FileSize))
		c.Header("Content-Type", mimeType)
		c.Header("Content-Length", strconv.FormatInt(contentLength, 10))
		setContentDisposition(c, verified.FileName)
		setAntiDownloadHeaders(c)
		w.WriteHeader(http.StatusPartialContent)
		return
	}

	// 9. Pipe: Telegram → Browser — create pipe AND read first chunk BEFORE writing 206,
	// so Telegram errors (e.g. FILE_REFERENCE_EXPIRED, FILE_MIGRATE, timeout) return a proper
	// HTTP 502 + X-Worker-Error header instead of a silent empty 206 body.
	pipe, err := newStreamPipeFn(streamCtx, botClient, location, start, end, log)
	if err != nil {
		log.Error("stream pipe create failed", zap.Error(err))
		recordWorkerError("pipe", "stream pipe create failed: "+err.Error())
		c.Header("X-Worker-Error", "stream pipe failed: "+err.Error())
		http.Error(w, "stream pipe failed: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer pipe.Close()

	firstBufSize := int64(256 * 1024)
	if contentLength < firstBufSize {
		firstBufSize = contentLength
	}
	firstBuf := make([]byte, firstBufSize)
	firstN, firstErr := pipe.Read(firstBuf)
	if firstN == 0 && firstErr != nil {
		if !isClientDisconnect(firstErr) {
			log.Error("telegram initial chunk fetch failed", zap.Error(firstErr))
			recordWorkerError("telegram", "initial chunk fetch failed: "+firstErr.Error())
			c.Header("X-Worker-Error", "telegram stream failed: "+firstErr.Error())
			http.Error(w, "telegram stream failed: "+firstErr.Error(), http.StatusBadGateway)
		}
		return
	}

	c.Header("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, verified.FileSize))
	c.Header("Content-Type", mimeType)
	c.Header("Content-Length", strconv.FormatInt(contentLength, 10))
	setContentDisposition(c, verified.FileName)
	setAntiDownloadHeaders(c)
	log.Debug("range request", zap.Int64("start", start), zap.Int64("end", end))
	w.WriteHeader(http.StatusPartialContent)
	recordWorkerSuccess()

	if _, err := w.Write(firstBuf[:firstN]); err != nil {
		if !isClientDisconnect(err) {
			log.Error("stream initial write error", zap.Error(err))
		}
		return
	}
	remaining := contentLength - int64(firstN)
	if remaining > 0 && firstErr == nil {
		copyBuf := make([]byte, 256*1024)
		if _, err := io.CopyBuffer(w, io.LimitReader(pipe, remaining), copyBuf); err != nil {
			if !isClientDisconnect(err) {
				log.Error("stream copy error", zap.Error(err))
				recordWorkerError("stream", "stream interrupted: "+err.Error())
			}
		}
	}
}

// normalizeWorkerMime matches main server's normalizeWatchMime so browsers play
// MKV/AVI/MOV/octet-stream lecture videos directly via <video>.
func normalizeWorkerMime(mime, fileName string) string {
	switch strings.ToLower(strings.TrimSpace(mime)) {
	case "video/x-matroska", "video/mkv", "video/x-msvideo", "video/avi", "video/quicktime":
		return "video/mp4"
	case "video/mp4", "video/webm", "video/ogg":
		return mime
	case "", "application/octet-stream":
		switch strings.ToLower(filepath.Ext(fileName)) {
		case ".webm":
			return "video/webm"
		case ".mp4", ".m4v", ".mkv", ".avi", ".mov", ".wmv", ".flv", ".3gp":
			return "video/mp4"
		case ".mp3":
			return "audio/mpeg"
		case ".pdf":
			return "application/pdf"
		}
		if mime == "" {
			return "application/octet-stream"
		}
		return mime
	default:
		if strings.HasPrefix(strings.ToLower(mime), "video/") {
			return "video/mp4"
		}
		return mime
	}
}

// buildLocation builds tg.InputFileLocationClass from token data.
// Token मध्ये file info असल्यामुळे Telegram API call नाही.
func buildLocation(v *workertoken.VerifyResult) (tg.InputFileLocationClass, bool) {
	if v.FileType == "photo" {
		return &tg.InputPhotoFileLocation{
			ID:            v.FileID,
			AccessHash:    v.AccessHash,
			FileReference: v.FileReference,
			ThumbSize:     v.ThumbSize,
		}, true
	}

	// document (video, pdf, etc.)
	return &tg.InputDocumentFileLocation{
		ID:            v.FileID,
		AccessHash:    v.AccessHash,
		FileReference: v.FileReference,
	}, false
}

// downloadPhoto downloads a photo chunk by chunk.
func downloadPhoto(c *gin.Context, api *tg.Client, location tg.InputFileLocationClass) ([]byte, error) {
	const chunkSize = 512 * 1024
	var buf bytes.Buffer
	var offset int64

	for {
		res, err := api.UploadGetFile(c, &tg.UploadGetFileRequest{
			Location: location,
			Offset:   offset,
			Limit:    chunkSize,
			Precise:  true,
		})
		if err != nil {
			return nil, fmt.Errorf("UploadGetFile offset=%d: %w", offset, err)
		}

		switch r := res.(type) {
		case *tg.UploadFile:
			chunk := r.GetBytes()
			if len(chunk) == 0 {
				return buf.Bytes(), nil
			}
			buf.Write(chunk)
			offset += int64(len(chunk))
			if len(chunk) < chunkSize {
				return buf.Bytes(), nil
			}
		case *tg.UploadFileCDNRedirect:
			return downloadFromCDN(r)
		default:
			return nil, fmt.Errorf("unexpected response type %T", res)
		}
	}
}

func downloadFromCDN(redirect *tg.UploadFileCDNRedirect) ([]byte, error) {
	url := fmt.Sprintf("https://cdn%d.telegram.org/file/%s",
		redirect.DCID, string(redirect.FileToken))
	resp, err := http.Get(url)
	if err != nil {
		return nil, fmt.Errorf("CDN fetch: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("CDN returned %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("CDN read: %w", err)
	}
	return data, nil
}

func setContentDisposition(c *gin.Context, fileName string) {
	if fileName == "" {
		fileName = "file"
	}
	ascii := make([]byte, 0, len(fileName))
	for i := 0; i < len(fileName); i++ {
		b := fileName[i]
		if b >= 0x20 && b <= 0x7e && b != '"' && b != '\\' {
			ascii = append(ascii, b)
		} else {
			ascii = append(ascii, '_')
		}
	}
	fallback := string(ascii)
	if fallback == "" {
		fallback = "file"
	}
	encoded := url.PathEscape(fileName)
	c.Header("Content-Disposition", fmt.Sprintf("inline; filename=\"%s\"; filename*=UTF-8''%s", fallback, encoded))
}

func setAntiDownloadHeaders(c *gin.Context) {
	c.Header("Cache-Control", "no-store, no-cache, must-revalidate")
	c.Header("Pragma", "no-cache")
	c.Header("X-Content-Type-Options", "nosniff")
}

func normalizeIP(ip string) string {
	parsed := net.ParseIP(ip)
	if parsed == nil {
		return ip
	}
	if v4 := parsed.To4(); v4 != nil {
		return v4.String()
	}
	return parsed.String()
}

func isClientDisconnect(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	for _, sub := range []string{"connection was aborted", "connection reset by peer", "broken pipe", "forcibly closed", "context canceled"} {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}
