// Package library defines the core music-library model and the Provider
// interface that every music source (demo, Tilda, Google Drive, ...) implements.
package library

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
)

// ErrNotFound is returned when a track does not exist in any provider.
var ErrNotFound = errors.New("track not found")

// Track is a single playable item, as exposed to clients.
type Track struct {
	ID       string `json:"id"` // globally unique: "<provider>:<local id>"
	Title    string `json:"title"`
	Artist   string `json:"artist"`
	Album    string `json:"album"`
	Duration int    `json:"duration"` // seconds; 0 if unknown
	Source   string `json:"source"`   // provider name, e.g. "demo", "gdrive"
}

// Stream is an open audio stream for a track. It mirrors the parts of an HTTP
// response the API layer needs to support seeking via Range requests.
type Stream struct {
	Body       io.ReadCloser
	StatusCode int         // 200 or 206
	Header     http.Header // Content-Type, Content-Length, Content-Range, Accept-Ranges, ...
}

// Provider is a source of tracks. Implementations must be safe for concurrent use.
type Provider interface {
	// Name is the short, stable identifier used as the track ID prefix.
	Name() string
	// Tracks lists all tracks this provider offers. IDs are provider-local.
	Tracks(ctx context.Context) ([]Track, error)
	// Open opens the audio for a provider-local track ID. rangeHeader is the
	// client's raw HTTP Range header (may be empty).
	Open(ctx context.Context, localID, rangeHeader string) (*Stream, error)
}

// Library aggregates multiple providers behind one catalog.
type Library struct {
	mu        sync.RWMutex
	providers map[string]Provider
}

func New(providers ...Provider) *Library {
	l := &Library{providers: map[string]Provider{}}
	for _, p := range providers {
		l.providers[p.Name()] = p
	}
	return l
}

// Tracks returns every track from every provider, with globally unique IDs.
func (l *Library) Tracks(ctx context.Context) ([]Track, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	names := make([]string, 0, len(l.providers))
	for n := range l.providers {
		names = append(names, n)
	}
	sort.Strings(names)

	var all []Track
	for _, n := range names {
		tracks, err := l.providers[n].Tracks(ctx)
		if err != nil {
			return nil, fmt.Errorf("provider %s: %w", n, err)
		}
		for _, t := range tracks {
			t.ID = n + ":" + t.ID
			t.Source = n
			all = append(all, t)
		}
	}
	return all, nil
}

// Open resolves a global track ID to its provider and opens the stream.
func (l *Library) Open(ctx context.Context, id, rangeHeader string) (*Stream, error) {
	name, localID, ok := strings.Cut(id, ":")
	if !ok {
		return nil, ErrNotFound
	}
	l.mu.RLock()
	p, ok := l.providers[name]
	l.mu.RUnlock()
	if !ok {
		return nil, ErrNotFound
	}
	return p.Open(ctx, localID, rangeHeader)
}
