package api

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func mp3BitrateForQuality(q string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(q)) {
	case "low", "mp3-128", "128k":
		return "128k", true
	case "high", "normal", "mp3", "mp3-320", "320k":
		return "320k", true
	default:
		return "", false
	}
}

func mp3CachePath(id, bitrate string) string {
	dir := filepath.Join(os.TempDir(), "cassete-mp3-cache")
	_ = os.MkdirAll(dir, 0o755)
	sum := sha256.Sum256([]byte(id + ":" + bitrate))
	return filepath.Join(dir, hex.EncodeToString(sum[:16])+".mp3")
}

// streamTranscodedMP3 serves a cached MP3 with full Range seeking if available,
// otherwise transcodes the upstream stream on the fly with ffmpeg while caching
// the complete MP3 to disk for subsequent seeks and replays.
func (s *Server) streamTranscodedMP3(w http.ResponseWriter, r *http.Request, id, bitrate string) bool {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		s.log.Warn("ffmpeg not found, falling back to lossless stream", "err", err)
		return false
	}

	cacheFile := mp3CachePath(id, bitrate)
	if f, err := os.Open(cacheFile); err == nil {
		defer f.Close()
		if info, err := f.Stat(); err == nil && info.Size() > 0 {
			w.Header().Set("Content-Type", "audio/mpeg")
			http.ServeContent(w, r, id+".mp3", info.ModTime(), f)
			return true
		}
	}

	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "audio/mpeg")
		w.WriteHeader(http.StatusOK)
		return true
	}

	// Open the full upstream stream (no Range header so ffmpeg gets a valid header).
	st, err := s.lib.Open(r.Context(), id, "")
	if err != nil {
		s.log.Error("open stream for transcode", "id", id, "err", err)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "could not open audio"})
		return true
	}
	defer st.Body.Close()

	args := []string{
		"-hide_banner",
		"-loglevel", "error",
		"-probesize", "32768",
		"-analyzeduration", "0",
		"-fflags", "+nobuffer",
	}
	if strings.Contains(strings.ToLower(st.Header.Get("Content-Type")), "flac") {
		args = append(args, "-f", "flac")
	}
	args = append(args,
		"-i", "pipe:0",
		"-vn",
		"-c:a", "libmp3lame",
		"-b:a", bitrate,
		"-compression_level", "7",
		"-flush_packets", "1",
		"-f", "mp3",
		"pipe:1",
	)
	cmd := exec.CommandContext(r.Context(), ffmpegPath, args...)
	cmd.Stdin = st.Body

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		s.log.Error("ffmpeg stdout pipe", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "transcode failed"})
		return true
	}

	if err := cmd.Start(); err != nil {
		s.log.Error("start ffmpeg", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "transcode failed"})
		return true
	}

	tmpFile, tmpErr := os.CreateTemp(filepath.Dir(cacheFile), "cassete-*.mp3.tmp")
	var dst io.Writer = &flushingWriter{w: w}
	if tmpErr == nil {
		dst = io.MultiWriter(&flushingWriter{w: w}, tmpFile)
	}

	w.Header().Set("Content-Type", "audio/mpeg")
	w.Header().Set("Accept-Ranges", "none")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	_, copyErr := io.Copy(dst, stdout)
	waitErr := cmd.Wait()

	if tmpErr == nil {
		tmpName := tmpFile.Name()
		_ = tmpFile.Close()
		if copyErr == nil && waitErr == nil && r.Context().Err() == nil {
			_ = os.Rename(tmpName, cacheFile)
		} else {
			_ = os.Remove(tmpName)
		}
	}

	if copyErr != nil && r.Context().Err() == nil {
		s.log.Warn("mp3 stream interrupted", "id", id, "err", copyErr)
	}
	return true
}

type flushingWriter struct {
	w http.ResponseWriter
}

func (f *flushingWriter) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	if flusher, ok := f.w.(http.Flusher); ok {
		flusher.Flush()
	}
	return n, err
}
