package tidal

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestScoreTrackCandidate(t *testing.T) {
	t.Run("exact ISRC match returns 200", func(t *testing.T) {
		target := trackMeta{Title: "Song X", Artist: "Artist Y", ISRC: "USQX91300108"}
		candidate := trackMeta{Title: "Different Title", Artists: []string{"Other"}, ISRC: "usqx91300108"}
		if got := ScoreTrackCandidate(candidate, target); got != 200 {
			t.Fatalf("expected 200, got %d", got)
		}
	})

	t.Run("matching title artist and duration scores >= 150", func(t *testing.T) {
		target := trackMeta{Title: "Get Lucky", Artist: "Daft Punk", Duration: 247}
		candidate := trackMeta{
			Title:    "Get Lucky (feat. Pharrell Williams)",
			Artists:  []string{"Daft Punk"},
			Duration: 248,
		}
		if got := ScoreTrackCandidate(candidate, target); got < 150 {
			t.Fatalf("expected >= 150, got %d", got)
		}
	})

	t.Run("mismatched tracks score 0", func(t *testing.T) {
		target := trackMeta{Title: "Bohemian Rhapsody", Artist: "Queen", Duration: 354}
		candidate := trackMeta{Title: "Karma Police", Artists: []string{"Radiohead"}, Duration: 264}
		if got := ScoreTrackCandidate(candidate, target); got != 0 {
			t.Fatalf("expected 0, got %d", got)
		}
	})
}

func TestExtractStreamURLFromManifest(t *testing.T) {
	manifestJSON, _ := json.Marshal(map[string]any{
		"mimeType": "audio/flac",
		"codecs":   "flac",
		"urls": []string{
			"https://audio.example/track-high.m4a",
			"https://audio.example/track-flac.flac",
		},
	})
	b64 := base64.StdEncoding.EncodeToString(manifestJSON)

	got := ExtractStreamURLFromManifest(b64)
	if got != "https://audio.example/track-flac.flac" {
		t.Fatalf("expected flac URL, got %q", got)
	}

	mpd := `<?xml version="1.0"?><MPD><Period><AdaptationSet><Representation><BaseURL>https://audio.example/direct.flac?a=1&amp;b=2</BaseURL></Representation></AdaptationSet></Period></MPD>`
	gotMPD := ExtractStreamURLFromManifest(base64.StdEncoding.EncodeToString([]byte(mpd)))
	if gotMPD != "https://audio.example/direct.flac?a=1&b=2" {
		t.Fatalf("expected MPD BaseURL, got %q", gotMPD)
	}
}

func TestProviderSearchAndStreamViaMonochrome(t *testing.T) {
	var upstreamHits atomic.Int32
	payload := "fLaC0123456789abcdef"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/oauth2/token":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"test-tidal-token","expires_in":3600}`))

		case r.Method == http.MethodGet && r.URL.Path == "/v1/search/tracks":
			if r.Header.Get("Authorization") != "Bearer test-tidal-token" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"items": [{
					"id": 1550546,
					"title": "One More Time",
					"duration": 320,
					"isrc": "GBDUW0000053",
					"artist": {"id": 10, "name": "Daft Punk"},
					"artists": [{"id": 10, "name": "Daft Punk"}],
					"album": {"id": 20, "title": "Discovery", "cover": "11111111-2222-3333-4444-555555555555"}
				}]
			}`))

		case r.Method == http.MethodGet && r.URL.Path == "/v1/tracks/1550546/":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"id": 1550546,
				"title": "One More Time",
				"duration": 320,
				"isrc": "GBDUW0000053",
				"artist": {"id": 10, "name": "Daft Punk"},
				"album": {"id": 20, "title": "Discovery", "cover": "11111111-2222-3333-4444-555555555555"}
			}`))

		case r.Method == http.MethodGet && r.URL.Path == "/mono/search/tracks":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"tracks": [{
					"id": "155102871061270528",
					"trackId": "155102871061270528",
					"title": "One More Time",
					"artistNames": ["Daft Punk"],
					"duration": 320357,
					"isrc": "GBDUW0000053",
					"playable": true
				}]
			}`))

		case r.Method == http.MethodGet && r.URL.Path == "/mono/track/155102871061270528":
			upstreamHits.Add(1)
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(payload))

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	p := New(Options{
		AuthURL:       srv.URL + "/v1/oauth2/token",
		APIV1URL:      srv.URL + "/v1",
		OpenAPIV2URL:  srv.URL + "/v2",
		MonochromeURL: srv.URL + "/mono",
		CacheDir:      t.TempDir(),
	})

	ctx := context.Background()
	tracks, err := p.Search(ctx, "daft punk")
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if len(tracks) != 1 || tracks[0].ID != "1550546" || tracks[0].Album != "Discovery" {
		t.Fatalf("unexpected tracks: %+v", tracks)
	}
	if !strings.Contains(tracks[0].Cover, "resources.tidal.com/images/11111111/2222/3333/4444/555555555555/320x320.jpg") {
		t.Fatalf("unexpected cover URL: %q", tracks[0].Cover)
	}

	st, err := p.Open(ctx, "1550546", "bytes=0-3")
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if st.StatusCode != http.StatusPartialContent {
		t.Fatalf("expected 206, got %d", st.StatusCode)
	}
	if gotCT := st.Header.Get("Content-Type"); gotCT != "audio/flac" {
		t.Fatalf("expected audio/flac, got %q", gotCT)
	}
	if gotCR := st.Header.Get("Content-Range"); gotCR != "bytes 0-3/20" {
		t.Fatalf("expected Content-Range bytes 0-3/20, got %q", gotCR)
	}
	body, _ := io.ReadAll(st.Body)
	st.Body.Close()
	if string(body) != "fLaC" {
		t.Fatalf("expected fLaC body, got %q", string(body))
	}

	// Second Range request (seek) must be served from local cache without hitting upstream again.
	st2, err := p.Open(ctx, "1550546", "bytes=4-9")
	if err != nil {
		t.Fatalf("second Open failed: %v", err)
	}
	body2, _ := io.ReadAll(st2.Body)
	st2.Body.Close()
	if string(body2) != "012345" {
		t.Fatalf("expected 012345, got %q", string(body2))
	}
	if hits := upstreamHits.Load(); hits != 1 {
		t.Fatalf("expected 1 upstream download across multiple Range requests, got %d", hits)
	}
}

func TestProviderHiFiInstanceFailover(t *testing.T) {
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/bad/"):
			w.WriteHeader(http.StatusTooManyRequests)

		case r.URL.Path == "/good/trackManifests/":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"id":"99","attributes":{"trackPresentation":"FULL","uri":"` + srvURL + `/signed.mpd"}}}`))

		case r.URL.Path == "/signed.mpd":
			manifestJSON := `{"mimeType":"audio/flac","urls":["` + srvURL + `/audio.flac"]}`
			_, _ = w.Write([]byte(manifestJSON))

		case r.URL.Path == "/audio.flac":
			w.Header().Set("Content-Type", "audio/flac")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("fLaC-hifi"))

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	p := New(Options{
		Instances:     []string{srv.URL + "/bad", srv.URL + "/good"},
		MonochromeURL: "",
		CacheDir:      t.TempDir(),
	})

	st, err := p.Open(context.Background(), "99", "")
	if err != nil {
		t.Fatalf("Open via hifi-api failover failed: %v", err)
	}
	defer st.Body.Close()

	body, _ := io.ReadAll(st.Body)
	if string(body) != "fLaC-hifi" {
		t.Fatalf("unexpected stream body: %q", string(body))
	}
}

func TestProviderArtistAndAlbum(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/oauth2/token":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"test-token","expires_in":3600}`))

		case r.URL.Path == "/v1/artists/64518":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":64518,"name":"Radiohead","picture":"2fecc844-307f-4dd6-9e13-81e406d62d9c","popularity":89}`))

		case r.URL.Path == "/v1/artists/64518/toptracks":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[{"id":58990486,"title":"Creep","duration":239,"artist":{"id":64518,"name":"Radiohead"},"album":{"id":58990484,"title":"Pablo Honey","cover":"ccc50c5e-b347-4faa-9524-924dc8f071fc"}}]}`))

		case r.URL.Path == "/v1/artists/64518/albums":
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Query().Get("filter") == "EPSANDSINGLES" {
				_, _ = w.Write([]byte(`{"items":[{"id":999,"title":"Spectre","releaseDate":"2015-12-25","numberOfTracks":1,"type":"SINGLE","cover":"aaaa1111-2222-3333-4444-555555555555"}]}`))
			} else {
				_, _ = w.Write([]byte(`{"items":[
					{"id":58990484,"title":"Pablo Honey","releaseDate":"1993-02-22","numberOfTracks":12,"type":"ALBUM","explicit":false,"cover":"ccc50c5e-b347-4faa-9524-924dc8f071fc"},
					{"id":58990485,"title":"Pablo Honey","releaseDate":"1993-02-22","numberOfTracks":12,"type":"ALBUM","explicit":true,"cover":"ccc50c5e-b347-4faa-9524-924dc8f071fc"},
					{"id":60215409,"title":"A Moon Shaped Pool","releaseDate":"2016-05-08","numberOfTracks":11,"type":"ALBUM","cover":"7dbf9462-427d-4109-8089-b4206ee4d9a4"}
				]}`))
			}

		case r.URL.Path == "/v1/albums/60215409":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":60215409,"title":"A Moon Shaped Pool","releaseDate":"2016-05-08","numberOfTracks":11,"type":"ALBUM","cover":"7dbf9462-427d-4109-8089-b4206ee4d9a4","artist":{"id":64518,"name":"Radiohead"}}`))

		case r.URL.Path == "/v1/albums/60215409/tracks":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[{"id":60215410,"title":"Burn the Witch","duration":220,"artist":{"id":64518,"name":"Radiohead"},"album":{"id":60215409,"title":"A Moon Shaped Pool"}}]}`))

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	p := New(Options{
		AuthURL:  srv.URL + "/v1/oauth2/token",
		APIV1URL: srv.URL + "/v1",
		CacheDir: t.TempDir(),
	})

	artist, err := p.Artist(context.Background(), "64518")
	if err != nil {
		t.Fatalf("Artist failed: %v", err)
	}
	if artist.Name != "Radiohead" || artist.Popularity != 89 {
		t.Fatalf("unexpected artist: %+v", artist)
	}
	if len(artist.PopularTracks) != 1 || artist.PopularTracks[0].Title != "Creep" {
		t.Fatalf("unexpected popular tracks: %+v", artist.PopularTracks)
	}
	// Duplicate Pablo Honey should be deduplicated to 1 (preferring explicit) + sorted newest-first.
	if len(artist.Albums) != 2 || artist.Albums[0].Title != "A Moon Shaped Pool" || artist.Albums[1].ID != "58990485" {
		t.Fatalf("unexpected albums: %+v", artist.Albums)
	}
	if len(artist.Singles) != 1 || artist.Singles[0].Title != "Spectre" {
		t.Fatalf("unexpected singles: %+v", artist.Singles)
	}

	album, err := p.Album(context.Background(), "60215409")
	if err != nil {
		t.Fatalf("Album failed: %v", err)
	}
	if album.Title != "A Moon Shaped Pool" || len(album.Tracks) != 1 || album.Tracks[0].Cover == "" {
		t.Fatalf("unexpected album: %+v", album)
	}
}
