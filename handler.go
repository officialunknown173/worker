package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gotd/td/tg"
	range_parser "github.com/quantumsheep/range-parser"
	"github.com/apm1432/worker/botpool"
	"github.com/apm1432/worker/config"
	"github.com/apm1432/worker/stream"
	workertoken "github.com/apm1432/worker/token"
	"go.uber.org/zap"
)

var log *zap.Logger

// deadStreamKeys — heartbeat ne invalid detect kela ki streamKey ithe store hoto.
// handleWorkerStream pratyek nava connection la ithe check karto — turant reject.
// 10 minute nantar auto-cleanup.
var deadStreamKeys sync.Map // streamKey (string) → struct{}

func setupRoutes(r *gin.Engine, l *zap.Logger) {
	log = l.Named("handler")
	r.GET("/", handleRoot)
	r.GET("/ping", handlePing)
	r.GET("/worker-stream/:workerToken", handleWorkerStream)
	r.HEAD("/worker-stream/:workerToken", handleWorkerStream)
	r.OPTIONS("/worker-stream/:workerToken", handleWorkerStreamOptions)
}

// GET / — browser ne worker URL directly open kela tar main server la redirect
func handleRoot(c *gin.Context) {
	http.Redirect(c.Writer, c.Request, config.C.MainServerURL, http.StatusFound)
}

// GET /ping — main server health check करतो हे endpoint
func handlePing(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"ok":          true,
		"mode":        "worker",
		"time":        time.Now().UTC().Format(time.RFC3339),
		"cached_bots": botpool.Count(),
	})
}

// startStreamHeartbeat launches a goroutine that polls main server every 5s.
// जर 2 consecutive checks fail झाले (key mismatch किंवा network error) तर
// cancel() call होतो → stream pipe बंद होतो → Telegram connection सुटतो.
//
// Parameters:
//   - ctx        : stream चा context (cancel झाला की goroutine थांबतो)
//   - cancel     : stream cancel करायचा function
//   - userID     : user चा hex ID (main server ला query करायला)
//   - streamKey  : या stream साठी issue केलेली unique key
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
			c.Header("X-Worker-Error", "worker token expired")
			http.Error(w, "worker stream token expired", http.StatusForbidden)
		case workertoken.ErrWrongType:
			c.Header("X-Worker-Error", "invalid token type")
			http.Error(w, "invalid token type for worker endpoint", http.StatusForbidden)
		default:
			c.Header("X-Worker-Error", "invalid worker token (STREAM_SECRET mismatch)")
			http.Error(w, "invalid worker stream token", http.StatusForbidden)
		}
		return
	}

	// 2. Direct browser navigation block
	if r.Header.Get("Sec-Fetch-Dest") == "document" {
		http.Error(w, "Direct stream access is not allowed.", http.StatusForbidden)
		return
	}

	// 2b. Range header mandatory — browser player always sends Range.
	// curl/wget/IDM without Range = full-file single-request download → block.
	// HEAD requests (metadata probe) are allowed without Range.
	if r.Header.Get("Range") == "" && r.Method != http.MethodHead {
		http.Error(w, "Range header required for streaming.", http.StatusBadRequest)
		return
	}

	// 2c. Sec-Fetch-Dest check — allow browsers/WebViews/Safari that omit Sec-Fetch-Dest (""),
	// while still blocking direct navigation ("document", "iframe", "object", etc.).
	secFetchDest := r.Header.Get("Sec-Fetch-Dest")
	if r.Method != http.MethodHead && secFetchDest != "" {
		allowedDest := map[string]bool{"video": true, "audio": true, "empty": true, "image": true}
		if !allowedDest[secFetchDest] {
			http.Error(w, "Direct stream access is not allowed.", http.StatusForbidden)
			return
		}
	}

	// 2c. Dead stream check — heartbeat ne invalid mark kela ka?
	if _, isDead := deadStreamKeys.Load(verified.StreamKey); isDead {
		http.Error(w, "Stream session replaced. Please reload the player.", http.StatusGone)
		return
	}


	// 3. Cancellable context — heartbeat goroutine याच ctx ला cancel करतो
	// जेणेकरून user ने नवीन stream सुरू केल्यावर हा stream instant बंद होईल.
	streamCtx, streamCancel := context.WithCancel(r.Context())
	defer streamCancel()

	// 4. Heartbeat goroutine — दर 5s ला main server ला check करतो.
	// StreamKey valid नसेल (user ने नवीन stream सुरू केला) तर
	// 2 consecutive failures नंतर streamCancel() call होतो.
	if verified.StreamKey != "" && config.C.MainServerURL != "" {
		startStreamHeartbeat(streamCtx, streamCancel, verified.UserID, verified.StreamKey)
	}

	// 5. Bot client — token मधील credentials वापरून (pool मधून cached/new)
	botClient, err := botpool.Get(verified.ApiID, verified.ApiHash, verified.BotToken)
	if err != nil {
		log.Error("bot client unavailable", zap.Error(err))
		http.Error(w, "bot client unavailable: "+err.Error(), http.StatusServiceUnavailable)
		return
	}

	log.Sugar().Debugf("worker-stream: msg=%d chan=%d bot=@%s",
		verified.MessageID, verified.ChannelID, botClient.Self.Username)

	// 6. File location — token मधूनच build करतो (Telegram query नाही!)
	location, isPhoto := buildLocation(verified)

	// 7. Photo (FileSize == 0)
	if isPhoto {
		data, err := downloadPhoto(c, botClient.API(), location)
		if err != nil {
			log.Error("photo download failed", zap.Error(err))
			http.Error(w, "failed to load photo: "+err.Error(), http.StatusInternalServerError)
			return
		}
		setContentDisposition(c, verified.FileName)
		c.Header("Content-Length", strconv.Itoa(len(data)))
		setAntiDownloadHeaders(c)
		if r.Method != "HEAD" {
			c.Data(http.StatusOK, verified.MimeType, data)
		}
		return
	}

	// 8. Range-aware streaming — Range header already validated above (mandatory).
	c.Header("Accept-Ranges", "bytes")
	var start, end int64
	rangeHeader := r.Header.Get("Range")

	mimeType := verified.MimeType
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}

	if rangeHeader == "" {
		if r.Method == http.MethodHead {
			c.Header("Content-Type", mimeType)
			c.Header("Content-Length", strconv.FormatInt(verified.FileSize, 10))
			setContentDisposition(c, verified.FileName)
			setAntiDownloadHeaders(c)
			w.WriteHeader(http.StatusOK)
			return
		}
		// Should not reach here (blocked above), but guard anyway.
		http.Error(w, "Range header required for streaming.", http.StatusBadRequest)
		return
	}

	ranges, err := range_parser.Parse(verified.FileSize, rangeHeader)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	start = ranges[0].Start
	end = ranges[0].End
	contentLength := end - start + 1

	c.Header("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, verified.FileSize))
	c.Header("Content-Type", mimeType)
	c.Header("Content-Length", strconv.FormatInt(contentLength, 10))
	setContentDisposition(c, verified.FileName)
	setAntiDownloadHeaders(c)
	log.Debug("range request", zap.Int64("start", start), zap.Int64("end", end))
	w.WriteHeader(http.StatusPartialContent)

	if r.Method == http.MethodHead {
		return
	}

	// 9. Pipe: Telegram → Browser — streamCtx वापरतो (heartbeat cancel करू शकतो)
	pipe, err := stream.NewStreamPipe(streamCtx, botClient, location, start, end, log)
	if err != nil {
		log.Error("stream pipe create failed", zap.Error(err))
		return
	}
	defer pipe.Close()

	if _, err := io.CopyN(w, pipe, contentLength); err != nil {
		if !isClientDisconnect(err) {
			log.Error("stream copy error", zap.Error(err))
		}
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

// normalizeIP — IPv4-mapped IPv6 normalize करतो.
// "::ffff:49.36.46.209" → "49.36.46.209"
// Token generate वेळी IPv6 होता, request IPv4 — same user, same device.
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
		if len(s) >= len(sub) {
			for i := 0; i <= len(s)-len(sub); i++ {
				if s[i:i+len(sub)] == sub {
					return true
				}
			}
		}
	}
	return false
}
