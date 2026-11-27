package tidal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cassete/cassete/server/internal/library"
)

// audioCache deduplicates concurrent and repeated Range requests for the same
// upstream track URL into a single progressive download to disk. This prevents
// browser Range probing and seeking from triggering upstream 429 rate limits
// (e.g. on tracks.monochrome.st) and makes seeking instantaneous.
type audioCache struct {
	dir     string
	client  *http.Client
	mu      sync.Mutex
	entries map[string]*cacheEntry
}

type cacheEntry struct {
	key      string
	filePath string

	ready        chan struct{}
	headerErr    error
	contentType  string
	totalSize    int64 // -1 if unknown
	etag         string
	lastModified string

	mu      sync.Mutex
	cond    *sync.Cond
	written int64
	done    bool
	dlErr   error
}

func newAudioCache(dir string, client *http.Client) *audioCache {
	if dir == "" {
		dir = filepath.Join(os.TempDir(), "cassete-tidal-cache")
	}
	_ = os.MkdirAll(dir, 0o755)
	return &audioCache{
		dir:     dir,
		client:  client,
		entries: make(map[string]*cacheEntry),
	}
}

func (c *audioCache) open(ctx context.Context, streamURL, rangeHeader string) (*library.Stream, error) {
	entry, err := c.getOrStart(ctx, streamURL)
	if err != nil {
		return nil, err
	}

	// Wait until the single upstream GET receives its response headers (or ctx cancels).
	select {
	case <-entry.ready:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	if entry.headerErr != nil {
		return nil, entry.headerErr
	}

	return entry.openRange(ctx, rangeHeader)
}

func (c *audioCache) getOrStart(ctx context.Context, streamURL string) (*cacheEntry, error) {
	sum := sha256.Sum256([]byte(streamURL))
	key := hex.EncodeToString(sum[:16])

	c.mu.Lock()
	if existing, ok := c.entries[key]; ok {
		// Check if an already-finished entry failed; if so, replace it.
		select {
		case <-existing.ready:
			existing.mu.Lock()
			failed := existing.headerErr != nil || (existing.done && existing.dlErr != nil)
			existing.mu.Unlock()
			if !failed {
				c.mu.Unlock()
				return existing, nil
			}
			delete(c.entries, key)
		default:
			c.mu.Unlock()
			return existing, nil
		}
	}

	filePath := filepath.Join(c.dir, key+".audio")
	entry := &cacheEntry{
		key:       key,
		filePath:  filePath,
		ready:     make(chan struct{}),
		totalSize: -1,
	}
	entry.cond = sync.NewCond(&entry.mu)

	// If the completed file already exists on disk from a previous run, reuse it.
	if info, err := os.Stat(filePath); err == nil && info.Size() > 0 {
		entry.contentType = "audio/flac"
		entry.totalSize = info.Size()
		entry.written = info.Size()
		entry.done = true
		entry.lastModified = info.ModTime().UTC().Format(http.TimeFormat)
		close(entry.ready)
		c.entries[key] = entry
		c.mu.Unlock()
		return entry, nil
	}

	c.entries[key] = entry
	c.mu.Unlock()

	go c.download(streamURL, entry)
	return entry, nil
}

func (c *audioCache) download(streamURL string, entry *cacheEntry) {
	// Detached background context so a single browser Range abort does not
	// cancel the shared download and force a redundant upstream request.
	dlCtx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	var (
		resp    *http.Response
		lastErr error
	)
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			if err := sleepContext(dlCtx, time.Duration(500*attempt)*time.Millisecond); err != nil {
				lastErr = err
				break
			}
		}

		req, err := http.NewRequestWithContext(dlCtx, http.MethodGet, streamURL, nil)
		if err != nil {
			lastErr = err
			break
		}
		req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

		r, err := c.client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("fetch tidal audio: %w", err)
			continue
		}

		if r.StatusCode == http.StatusOK {
			resp = r
			break
		}
		r.Body.Close()

		if r.StatusCode == http.StatusNotFound {
			lastErr = library.ErrNotFound
			break
		}
		if r.StatusCode == http.StatusTooManyRequests ||
			r.StatusCode == http.StatusBadGateway ||
			r.StatusCode == http.StatusServiceUnavailable ||
			r.StatusCode == http.StatusGatewayTimeout {
			lastErr = fmt.Errorf("fetch tidal audio: upstream status %s", r.Status)
			continue
		}
		lastErr = fmt.Errorf("fetch tidal audio: upstream status %s", r.Status)
		break
	}

	if resp == nil {
		entry.headerErr = lastErr
		close(entry.ready)
		c.evictFailed(entry)
		return
	}
	defer resp.Body.Close()

	tmpPath := entry.filePath + ".part"
	f, err := os.Create(tmpPath)
	if err != nil {
		entry.headerErr = fmt.Errorf("create audio cache file: %w", err)
		close(entry.ready)
		c.evictFailed(entry)
		return
	}

	ct := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type")))
	if ct == "" || ct == "application/octet-stream" || ct == "binary/octet-stream" {
		ct = "audio/flac"
	}
	entry.contentType = ct
	entry.totalSize = resp.ContentLength
	entry.etag = resp.Header.Get("ETag")
	entry.lastModified = resp.Header.Get("Last-Modified")

	// Point readers at the active .part file while downloading.
	entry.mu.Lock()
	entry.filePath = tmpPath
	entry.mu.Unlock()
	close(entry.ready)

	buf := make([]byte, 32*1024)
	var dlErr error
	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			if _, wErr := f.Write(buf[:n]); wErr != nil {
				dlErr = wErr
				break
			}
			entry.mu.Lock()
			entry.written += int64(n)
			entry.cond.Broadcast()
			entry.mu.Unlock()
		}
		if rErr != nil {
			if !errors.Is(rErr, io.EOF) {
				dlErr = rErr
			}
			break
		}
	}

	_ = f.Close()

	if dlErr == nil && entry.totalSize > 0 && entry.written < entry.totalSize {
		dlErr = io.ErrUnexpectedEOF
	}

	if dlErr != nil {
		_ = os.Remove(tmpPath)
		entry.mu.Lock()
		entry.dlErr = dlErr
		entry.done = true
		entry.cond.Broadcast()
		entry.mu.Unlock()
		c.evictFailed(entry)
		return
	}

	finalPath := strings.TrimSuffix(tmpPath, ".part")
	if err := os.Rename(tmpPath, finalPath); err == nil {
		entry.mu.Lock()
		entry.filePath = finalPath
		entry.done = true
		if entry.totalSize < 0 {
			entry.totalSize = entry.written
		}
		entry.cond.Broadcast()
		entry.mu.Unlock()
		return
	}

	entry.mu.Lock()
	entry.done = true
	if entry.totalSize < 0 {
		entry.totalSize = entry.written
	}
	entry.cond.Broadcast()
	entry.mu.Unlock()
}

func (c *audioCache) evictFailed(entry *cacheEntry) {
	c.mu.Lock()
	if c.entries[entry.key] == entry {
		delete(c.entries, entry.key)
	}
	c.mu.Unlock()
}

func (e *cacheEntry) openRange(ctx context.Context, rangeHeader string) (*library.Stream, error) {
	hdr := make(http.Header)
	hdr.Set("Content-Type", e.contentType)
	hdr.Set("Accept-Ranges", "bytes")
	if e.etag != "" {
		hdr.Set("ETag", e.etag)
	}
	if e.lastModified != "" {
		hdr.Set("Last-Modified", e.lastModified)
	}

	total := e.totalSize
	start := int64(0)
	end := int64(-1)
	status := http.StatusOK

	if total > 0 && strings.TrimSpace(rangeHeader) != "" {
		s, en, ok := parseSingleByteRange(rangeHeader, total)
		if !ok {
			hdr.Set("Content-Range", fmt.Sprintf("bytes */%d", total))
			return &library.Stream{
				Body:       io.NopCloser(strings.NewReader("")),
				StatusCode: http.StatusRequestedRangeNotSatisfiable,
				Header:     hdr,
			}, nil
		}
		start = s
		end = en
		status = http.StatusPartialContent
		hdr.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
		hdr.Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	} else if total > 0 {
		end = total - 1
		hdr.Set("Content-Length", strconv.FormatInt(total, 10))
	}

	reader := &progressiveReader{
		ctx:   ctx,
		entry: e,
		pos:   start,
		end:   end,
	}
	return &library.Stream{
		Body:       reader,
		StatusCode: status,
		Header:     hdr,
	}, nil
}

// parseSingleByteRange parses an HTTP Range header ("bytes=start-end",
// "bytes=start-", or "bytes=-suffix") for a resource of known length total > 0.
func parseSingleByteRange(raw string, total int64) (start, end int64, ok bool) {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(strings.ToLower(raw), "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(raw[len("bytes="):])
	if i := strings.IndexByte(spec, ','); i >= 0 {
		spec = strings.TrimSpace(spec[:i])
	}
	dash := strings.IndexByte(spec, '-')
	if dash < 0 {
		return 0, 0, false
	}
	startStr := strings.TrimSpace(spec[:dash])
	endStr := strings.TrimSpace(spec[dash+1:])

	if startStr == "" {
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false
		}
		if suffix >= total {
			return 0, total - 1, true
		}
		return total - suffix, total - 1, true
	}

	s, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || s < 0 || s >= total {
		return 0, 0, false
	}
	if endStr == "" {
		return s, total - 1, true
	}
	en, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || en < s {
		return 0, 0, false
	}
	if en >= total {
		en = total - 1
	}
	return s, en, true
}

type progressiveReader struct {
	ctx   context.Context
	entry *cacheEntry
	file  *os.File
	path  string
	pos   int64
	end   int64 // inclusive; -1 if unknown total length
}

func (r *progressiveReader) Read(p []byte) (int, error) {
	if r.end >= 0 && r.pos > r.end {
		return 0, io.EOF
	}

	stop := context.AfterFunc(r.ctx, func() {
		r.entry.mu.Lock()
		r.entry.cond.Broadcast()
		r.entry.mu.Unlock()
	})
	defer stop()

	r.entry.mu.Lock()
	for r.entry.written <= r.pos && !r.entry.done && r.ctx.Err() == nil {
		r.entry.cond.Wait()
	}
	written := r.entry.written
	done := r.entry.done
	dlErr := r.entry.dlErr
	currentPath := r.entry.filePath
	r.entry.mu.Unlock()

	if r.ctx.Err() != nil {
		return 0, r.ctx.Err()
	}
	if written <= r.pos {
		if dlErr != nil {
			return 0, dlErr
		}
		if done {
			return 0, io.EOF
		}
	}

	if r.file == nil || r.path != currentPath {
		if r.file != nil {
			_ = r.file.Close()
			r.file = nil
		}
		f, err := os.Open(currentPath)
		if err != nil {
			// Handle rare race when .part was just renamed to finalPath.
			r.entry.mu.Lock()
			currentPath = r.entry.filePath
			r.entry.mu.Unlock()
			f, err = os.Open(currentPath)
			if err != nil {
				return 0, err
			}
		}
		r.file = f
		r.path = currentPath
	}

	maxRead := written - r.pos
	if r.end >= 0 {
		if rem := r.end - r.pos + 1; rem < maxRead {
			maxRead = rem
		}
	}
	if int64(len(p)) > maxRead {
		p = p[:maxRead]
	}

	n, err := r.file.ReadAt(p, r.pos)
	r.pos += int64(n)
	if n > 0 && errors.Is(err, io.EOF) {
		return n, nil
	}
	return n, err
}

func (r *progressiveReader) Close() error {
	if r.file != nil {
		err := r.file.Close()
		r.file = nil
		return err
	}
	return nil
}
