// Package library defines the core music-library model and the Provider
// interface that every music source (demo, Tidal, Google Drive, ...) implements.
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

// ErrNotFound is returned when a track, artist, or album does not exist in any provider.
var ErrNotFound = errors.New("track not found")

// Track is a single playable item, as exposed to clients.
type Track struct {
	ID       string `json:"id"` // globally unique: "<provider>:<local id>"
	Title    string `json:"title"`
	Artist   string `json:"artist"`
	ArtistID string `json:"artistId,omitempty"` // globally unique: "<provider>:<local artist id>"
	Album    string `json:"album"`
	AlbumID  string `json:"albumId,omitempty"` // globally unique: "<provider>:<local album id>"
	Duration int    `json:"duration"`          // seconds; 0 if unknown
	Cover    string `json:"cover,omitempty"`   // album cover image URL
	Source   string `json:"source"`            // provider name, e.g. "demo", "tidal"
}

// Album is a release entry as exposed on artist pages and album detail views.
type Album struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Artist      string `json:"artist"`
	ArtistID    string `json:"artistId,omitempty"`
	ReleaseDate string `json:"releaseDate,omitempty"`
	TrackCount  int    `json:"trackCount,omitempty"`
	Type        string `json:"type,omitempty"` // "ALBUM", "EP", "SINGLE"
	Cover       string `json:"cover,omitempty"`
	Source      string `json:"source"`
}

// Artist is an artist profile page with popular tracks and discography.
type Artist struct {
	ID            string  `json:"id"`
	Name          string  `json:"name"`
	Picture       string  `json:"picture,omitempty"`
	Popularity    int     `json:"popularity,omitempty"`
	Source        string  `json:"source"`
	PopularTracks []Track `json:"popularTracks"`
	Albums        []Album `json:"albums"`
	Singles       []Album `json:"singles"`
}

// AlbumDetail is an album with its full track listing.
type AlbumDetail struct {
	Album
	Tracks []Track `json:"tracks"`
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

// Searcher is an optional interface implemented by providers that can search
// a remote catalog (e.g. Tidal). Providers that do not implement Searcher are
// searched by filtering their Tracks list.
type Searcher interface {
	Search(ctx context.Context, query string) ([]Track, error)
}

// ArtistProvider is an optional interface implemented by providers that expose
// rich artist pages with popular tracks and discography.
type ArtistProvider interface {
	Artist(ctx context.Context, localID string) (*Artist, error)
}

// AlbumProvider is an optional interface implemented by providers that expose
// full album tracklists.
type AlbumProvider interface {
	Album(ctx context.Context, localID string) (*AlbumDetail, error)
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

	names := l.sortedProviderNames()

	var all []Track
	for _, n := range names {
		tracks, err := l.providers[n].Tracks(ctx)
		if err != nil {
			return nil, fmt.Errorf("provider %s: %w", n, err)
		}
		for _, t := range tracks {
			all = append(all, qualifyTrack(n, t))
		}
	}
	return all, nil
}

// Search queries every provider for tracks matching query, with globally unique IDs.
func (l *Library) Search(ctx context.Context, query string) ([]Track, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return l.Tracks(ctx)
	}

	l.mu.RLock()
	defer l.mu.RUnlock()

	names := l.sortedProviderNames()
	qLower := strings.ToLower(q)

	var all []Track
	for _, n := range names {
		p := l.providers[n]
		var (
			tracks []Track
			err    error
		)
		if s, ok := p.(Searcher); ok {
			tracks, err = s.Search(ctx, q)
			if err != nil {
				return nil, fmt.Errorf("provider %s search: %w", n, err)
			}
		} else {
			raw, err := p.Tracks(ctx)
			if err != nil {
				return nil, fmt.Errorf("provider %s: %w", n, err)
			}
			for _, t := range raw {
				if matchesQuery(t, qLower) {
					tracks = append(tracks, t)
				}
			}
		}
		for _, t := range tracks {
			all = append(all, qualifyTrack(n, t))
		}
	}
	return all, nil
}

// Artist returns an artist's profile, popular tracks, and albums.
func (l *Library) Artist(ctx context.Context, id string) (*Artist, error) {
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

	if ap, ok := p.(ArtistProvider); ok {
		a, err := ap.Artist(ctx, localID)
		if err != nil {
			return nil, err
		}
		return qualifyArtist(name, a), nil
	}

	// Synthesize an artist page from providers without a native ArtistProvider (e.g. demo).
	tracks, err := p.Tracks(ctx)
	if err != nil {
		return nil, err
	}
	var (
		artistName string
		matched    []Track
		albumOrder []string
		albumMap   = make(map[string]*Album)
	)
	for _, raw := range tracks {
		qt := qualifyTrack(name, raw)
		if qt.ArtistID != id {
			continue
		}
		if artistName == "" {
			artistName = qt.Artist
		}
		matched = append(matched, qt)
		if qt.AlbumID != "" {
			if alb, exists := albumMap[qt.AlbumID]; exists {
				alb.TrackCount++
			} else {
				albumOrder = append(albumOrder, qt.AlbumID)
				albumMap[qt.AlbumID] = &Album{
					ID:         qt.AlbumID,
					Title:      qt.Album,
					Artist:     qt.Artist,
					ArtistID:   qt.ArtistID,
					TrackCount: 1,
					Type:       "ALBUM",
					Cover:      qt.Cover,
					Source:     name,
				}
			}
		}
	}
	if len(matched) == 0 {
		return nil, ErrNotFound
	}
	albums := make([]Album, 0, len(albumOrder))
	for _, aid := range albumOrder {
		albums = append(albums, *albumMap[aid])
	}
	return &Artist{
		ID:            id,
		Name:          artistName,
		Source:        name,
		PopularTracks: matched,
		Albums:        albums,
		Singles:       []Album{},
	}, nil
}

// Album returns an album's metadata and full tracklist.
func (l *Library) Album(ctx context.Context, id string) (*AlbumDetail, error) {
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

	if ap, ok := p.(AlbumProvider); ok {
		alb, err := ap.Album(ctx, localID)
		if err != nil {
			return nil, err
		}
		return qualifyAlbumDetail(name, alb), nil
	}

	tracks, err := p.Tracks(ctx)
	if err != nil {
		return nil, err
	}
	var matched []Track
	for _, raw := range tracks {
		qt := qualifyTrack(name, raw)
		if qt.AlbumID == id {
			matched = append(matched, qt)
		}
	}
	if len(matched) == 0 {
		return nil, ErrNotFound
	}
	first := matched[0]
	return &AlbumDetail{
		Album: Album{
			ID:         id,
			Title:      first.Album,
			Artist:     first.Artist,
			ArtistID:   first.ArtistID,
			TrackCount: len(matched),
			Type:       "ALBUM",
			Cover:      first.Cover,
			Source:     name,
		},
		Tracks: matched,
	}, nil
}

func (l *Library) sortedProviderNames() []string {
	names := make([]string, 0, len(l.providers))
	for n := range l.providers {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func matchesQuery(t Track, qLower string) bool {
	return strings.Contains(strings.ToLower(t.Title), qLower) ||
		strings.Contains(strings.ToLower(t.Artist), qLower) ||
		strings.Contains(strings.ToLower(t.Album), qLower)
}

func qualifyID(provider, localID string) string {
	if localID == "" {
		return ""
	}
	if strings.HasPrefix(localID, provider+":") {
		return localID
	}
	return provider + ":" + localID
}

func slugID(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	prevDash := false
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			prevDash = false
		} else if !prevDash && b.Len() > 0 {
			b.WriteByte('-')
			prevDash = true
		}
	}
	return strings.TrimRight(b.String(), "-")
}

func qualifyTrack(provider string, t Track) Track {
	t.ID = qualifyID(provider, t.ID)
	t.Source = provider
	if t.ArtistID != "" {
		t.ArtistID = qualifyID(provider, t.ArtistID)
	} else if t.Artist != "" {
		t.ArtistID = qualifyID(provider, slugID(t.Artist))
	}
	if t.AlbumID != "" {
		t.AlbumID = qualifyID(provider, t.AlbumID)
	} else if t.Album != "" {
		t.AlbumID = qualifyID(provider, slugID(t.Album))
	}
	return t
}

func qualifyAlbum(provider string, a Album) Album {
	a.ID = qualifyID(provider, a.ID)
	a.Source = provider
	if a.ArtistID != "" {
		a.ArtistID = qualifyID(provider, a.ArtistID)
	} else if a.Artist != "" {
		a.ArtistID = qualifyID(provider, slugID(a.Artist))
	}
	return a
}

func qualifyArtist(provider string, a *Artist) *Artist {
	out := *a
	out.ID = qualifyID(provider, out.ID)
	out.Source = provider
	out.PopularTracks = make([]Track, len(a.PopularTracks))
	for i, t := range a.PopularTracks {
		out.PopularTracks[i] = qualifyTrack(provider, t)
	}
	out.Albums = make([]Album, len(a.Albums))
	for i, alb := range a.Albums {
		out.Albums[i] = qualifyAlbum(provider, alb)
	}
	out.Singles = make([]Album, len(a.Singles))
	for i, alb := range a.Singles {
		out.Singles[i] = qualifyAlbum(provider, alb)
	}
	return &out
}

func qualifyAlbumDetail(provider string, a *AlbumDetail) *AlbumDetail {
	out := &AlbumDetail{
		Album:  qualifyAlbum(provider, a.Album),
		Tracks: make([]Track, len(a.Tracks)),
	}
	for i, t := range a.Tracks {
		out.Tracks[i] = qualifyTrack(provider, t)
	}
	return out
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
