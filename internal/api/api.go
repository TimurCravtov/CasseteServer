// Package api exposes the library over HTTP.
//
//	GET /api/health               -> {"status":"ok"}
//	GET /api/tracks[?q=...]       -> [Track, ...]
//	GET /api/tracks/{id}/stream   -> audio bytes (supports Range for seeking)
//	GET /api/artists/{id}         -> Artist (popular tracks, albums, singles)
//	GET /api/albums/{id}          -> AlbumDetail (album metadata + tracks)
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/cassete/cassete/server/internal/library"
)

type Server struct {
	lib        *library.Library
	log        *slog.Logger
	prefetchMu sync.Mutex
	prefetchIn map[string]time.Time
}

func New(lib *library.Library, log *slog.Logger) *Server {
	return &Server{
		lib:        lib,
		log:        log,
		prefetchIn: make(map[string]time.Time),
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", s.health)
	mux.HandleFunc("GET /api/tracks", s.listTracks)
	mux.HandleFunc("GET /api/tracks/{id}/stream", s.streamTrack)
	mux.HandleFunc("GET /api/tracks/{id}/prefetch", s.prefetchTrack)
	mux.HandleFunc("GET /api/artists/{id}", s.getArtist)
	mux.HandleFunc("GET /api/albums/{id}", s.getAlbum)
	mux.HandleFunc("GET /api/cover", s.proxyCover)
	return withCORS(mux)
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) listTracks(w http.ResponseWriter, r *http.Request) {
	var (
		tracks []library.Track
		err    error
	)
	if q := strings.TrimSpace(r.URL.Query().Get("q")); q != "" {
		tracks, err = s.lib.Search(r.Context(), q)
	} else {
		tracks, err = s.lib.Tracks(r.Context())
	}
	if err != nil {
		s.log.Error("list tracks", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not list tracks"})
		return
	}
	if tracks == nil {
		tracks = []library.Track{}
	}
	writeJSON(w, http.StatusOK, tracks)
}

// streamHeaders are forwarded from the provider to the client.
var streamHeaders = []string{
	"Content-Type", "Content-Length", "Content-Range", "Accept-Ranges",
	"ETag", "Last-Modified",
}

func (s *Server) streamTrack(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if bitrate, ok := mp3BitrateForQuality(r.URL.Query().Get("quality")); ok {
		if s.streamTranscodedMP3(w, r, id, bitrate) {
			return
		}
	}

	st, err := s.lib.Open(r.Context(), id, r.Header.Get("Range"))
	if errors.Is(err, library.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "track not found"})
		return
	}
	if err != nil {
		s.log.Error("open stream", "id", id, "err", err)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "could not open audio"})
		return
	}
	defer st.Body.Close()

	for _, h := range streamHeaders {
		if v := st.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	if w.Header().Get("Accept-Ranges") == "" {
		w.Header().Set("Accept-Ranges", "bytes")
	}
	w.WriteHeader(st.StatusCode)
	if r.Method == http.MethodHead {
		return
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	if _, err := io.Copy(&flushingWriter{w: w}, st.Body); err != nil && r.Context().Err() == nil {
		s.log.Warn("stream interrupted", "id", id, "err", err)
	}
}

// prefetchTrack warms track metadata, upstream stream resolution, and the
// progressive disk cache in the background so playback starts immediately.
func (s *Server) prefetchTrack(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	s.prefetchMu.Lock()
	if ts, ok := s.prefetchIn[id]; ok && time.Since(ts) < 2*time.Minute {
		s.prefetchMu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		return
	}
	s.prefetchIn[id] = time.Now()
	s.prefetchMu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		st, err := s.lib.Open(ctx, id, "bytes=0-1")
		if err == nil && st != nil && st.Body != nil {
			_ = st.Body.Close()
		}
	}()

	w.WriteHeader(http.StatusAccepted)
}

func (s *Server) getArtist(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	artist, err := s.lib.Artist(r.Context(), id)
	if errors.Is(err, library.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "artist not found"})
		return
	}
	if err != nil {
		s.log.Error("get artist", "id", id, "err", err)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "could not load artist"})
		return
	}
	writeJSON(w, http.StatusOK, artist)
}

func (s *Server) getAlbum(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	album, err := s.lib.Album(r.Context(), id)
	if errors.Is(err, library.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "album not found"})
		return
	}
	if err != nil {
		s.log.Error("get album", "id", id, "err", err)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "could not load album"})
		return
	}
	writeJSON(w, http.StatusOK, album)
}

var coverClient = &http.Client{Timeout: 8 * time.Second}

// proxyCover proxies album artwork from allowed hosts with CORS headers so the
// client can sample dominant colors on a <canvas>.
func (s *Server) proxyCover(w http.ResponseWriter, r *http.Request) {
	raw := strings.TrimSpace(r.URL.Query().Get("url"))
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || (u.Host != "resources.tidal.com" && u.Host != "tracks.monochrome.st") {
		http.Error(w, "invalid cover url", http.StatusBadRequest)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, u.String(), nil)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	resp, err := coverClient.Do(req)
	if err != nil {
		http.Error(w, "cover fetch failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		w.WriteHeader(resp.StatusCode)
		return
	}
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.Header().Set("Cache-Control", "public, max-age=86400")
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, 2<<20))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// withCORS allows the web client to talk to the API from another origin.
// In development the Vite proxy makes this unnecessary, but it keeps direct
// access (e.g. a separately hosted client) working.
func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Range")
		w.Header().Set("Access-Control-Expose-Headers", "Content-Length, Content-Range, Accept-Ranges")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
