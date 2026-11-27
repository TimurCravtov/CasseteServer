// Package demo is a placeholder provider with a made-up catalog. Every track
// streams one of the freely available SoundHelix example songs
// (https://www.soundhelix.com/audio-examples) so the client has real audio to
// play until real sources (Tilda, Google Drive, ...) are wired in.
package demo

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/cassete/cassete/server/internal/library"
)

const upstreamURL = "https://www.soundhelix.com/examples/mp3/SoundHelix-Song-%d.mp3"

// soundHelixSongs is how many example songs SoundHelix publishes.
const soundHelixSongs = 16

type entry struct {
	library.Track
	song int // SoundHelix song number backing this track
}

var catalog = []entry{
	{library.Track{Title: "Side A", Artist: "The Tape Heads", Album: "Rewind"}, 1},
	{library.Track{Title: "Chrome Oxide", Artist: "The Tape Heads", Album: "Rewind"}, 2},
	{library.Track{Title: "Wow & Flutter", Artist: "The Tape Heads", Album: "Rewind"}, 3},
	{library.Track{Title: "Pencil Fix", Artist: "The Tape Heads", Album: "Rewind"}, 4},
	{library.Track{Title: "Night Drive", Artist: "Neon Reels", Album: "Midnight Mixtape"}, 5},
	{library.Track{Title: "Auto-Reverse", Artist: "Neon Reels", Album: "Midnight Mixtape"}, 6},
	{library.Track{Title: "Dolby B", Artist: "Neon Reels", Album: "Midnight Mixtape"}, 7},
	{library.Track{Title: "Low Battery", Artist: "Neon Reels", Album: "Midnight Mixtape"}, 8},
	{library.Track{Title: "Walkman Sunrise", Artist: "Analog Hearts", Album: "C90"}, 9},
	{library.Track{Title: "Hiss", Artist: "Analog Hearts", Album: "C90"}, 10},
	{library.Track{Title: "Blank Label", Artist: "Analog Hearts", Album: "C90"}, 11},
	{library.Track{Title: "Fast Forward", Artist: "Analog Hearts", Album: "C90"}, 12},
	{library.Track{Title: "Radio Rip", Artist: "Mono Deck", Album: "Recorded Off The Air"}, 13},
	{library.Track{Title: "Tangled", Artist: "Mono Deck", Album: "Recorded Off The Air"}, 14},
	{library.Track{Title: "Play / Record", Artist: "Mono Deck", Album: "Recorded Off The Air"}, 15},
	{library.Track{Title: "Last Song On The Tape", Artist: "Mono Deck", Album: "Recorded Off The Air"}, 16},
}

type Provider struct {
	client *http.Client
}

func New() *Provider {
	// No overall timeout: streams are long-lived. Cancellation comes from the
	// request context when the client disconnects.
	return &Provider{client: &http.Client{Transport: &http.Transport{
		ResponseHeaderTimeout: 15 * time.Second,
	}}}
}

func (p *Provider) Name() string { return "demo" }

func (p *Provider) Tracks(ctx context.Context) ([]library.Track, error) {
	out := make([]library.Track, len(catalog))
	for i, e := range catalog {
		t := e.Track
		t.ID = strconv.Itoa(i + 1)
		out[i] = t
	}
	return out, nil
}

func (p *Provider) Open(ctx context.Context, localID, rangeHeader string) (*library.Stream, error) {
	n, err := strconv.Atoi(localID)
	if err != nil || n < 1 || n > len(catalog) {
		return nil, library.ErrNotFound
	}
	song := (catalog[n-1].song-1)%soundHelixSongs + 1

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf(upstreamURL, song), nil)
	if err != nil {
		return nil, err
	}
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch demo audio: %w", err)
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusPartialContent, http.StatusRequestedRangeNotSatisfiable:
	default:
		resp.Body.Close()
		return nil, fmt.Errorf("fetch demo audio: upstream status %s", resp.Status)
	}
	return &library.Stream{Body: resp.Body, StatusCode: resp.StatusCode, Header: resp.Header}, nil
}
