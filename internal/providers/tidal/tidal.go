// Package tidal implements a library.Provider that searches and streams music
// from TIDAL the way Monochrome (https://github.com/monochrome-music/monochrome)
// does:
//
//  1. HiFiClient: authenticates with TIDAL's OAuth2 token endpoint using
//     Monochrome's browser client credentials (or a user refresh token) to
//     search the TIDAL catalog (/v1/search/tracks) and fetch track metadata
//     including ISRC (/v1/tracks/{id}).
//  2. LosslessAPI (hifi-api instances & manifests): queries configured
//     hifi-api instances with automatic failover (/trackManifests/ and
//     /track/) and decodes base64/JSON/DASH playback manifests, prioritizing
//     lossless FLAC URLs.
//  3. TracksStreamerAPI (tracks.monochrome.st): resolves TIDAL tracks (by
//     exact ISRC match or fuzzy title + artist + duration scoring) or native
//     Monochrome snowflake IDs to direct lossless FLAC streams at
//     https://tracks.monochrome.st/track/{id}, forwarding HTTP Range headers
//     for seeking.
package tidal

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/cassete/cassete/server/internal/library"
)

const (
	// Default Monochrome HiFiClient browser credentials (from Monochrome's js/HiFi.ts).
	BrowserClientID     = "txNoH4kkV41MfH25"
	BrowserClientSecret = "dQjy0MinCEvxi1O4UmxvxWnDjt4cgHBPw8ll6nYBk98="

	DefaultAuthURL       = "https://auth.tidal.com/v1/oauth2/token"
	DefaultAPIV1URL      = "https://api.tidal.com/v1"
	DefaultOpenAPIV2URL  = "https://openapi.tidal.com/v2"
	DefaultMonochromeURL = "https://tracks.monochrome.st"

	DefaultCountryCode = "US"
	DefaultQuality     = "LOSSLESS"
	DefaultQuery       = "Daft Punk"
)

// Options configures the Tidal / Monochrome provider. Zero values fall back to
// environment variables and then Monochrome's defaults.
type Options struct {
	ClientID      string
	ClientSecret  string
	RefreshToken  string
	Token         string
	CountryCode   string
	Quality       string
	DefaultQuery  string
	AuthURL       string
	APIV1URL      string
	OpenAPIV2URL  string
	MonochromeURL string
	// Instances is an optional list of hifi-api compatible base URLs used for
	// /trackManifests/, /track/, /info/, and /search/ failover.
	Instances []string
	// CacheDir is where downloaded tracks are progressively cached for seeking
	// and deduplicating upstream requests. Defaults to a directory in os.TempDir().
	CacheDir string
	// APIClient is used for short metadata/search/manifest requests.
	APIClient *http.Client
	// StreamClient is used for long-lived audio stream requests.
	StreamClient *http.Client
}

type trackMeta struct {
	ID       string
	Title    string
	Artist   string
	ArtistID string
	Artists  []string
	Album    string
	AlbumID  string
	Duration int // seconds
	Cover    string
	ISRC     string
}

type cachedStream struct {
	url       string
	expiresAt time.Time
}

// Provider implements library.Provider and library.Searcher.
type Provider struct {
	clientID      string
	clientSecret  string
	refreshToken  string
	countryCode   string
	quality       string
	defaultQuery  string
	authURL       string
	apiV1URL      string
	openAPIV2URL  string
	monochromeURL string
	instances     []string

	apiClient    *http.Client
	streamClient *http.Client
	audioCache   *audioCache

	tokenMu     sync.Mutex
	token       string
	tokenExpiry time.Time

	cacheMu         sync.RWMutex
	metaCache       map[string]trackMeta
	resolutionCache map[string]string
	streamCache     map[string]cachedStream
	defaultTracks   []library.Track
	defaultExpiry   time.Time
}

// New creates a Tidal provider configured with Monochrome's defaults and any
// overrides from opts or environment variables.
func New(opts ...Options) *Provider {
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}

	apiClient := o.APIClient
	if apiClient == nil {
		apiClient = &http.Client{Timeout: 12 * time.Second}
	}
	streamClient := o.StreamClient
	if streamClient == nil {
		streamClient = &http.Client{
			Transport: &http.Transport{
				ResponseHeaderTimeout: 20 * time.Second,
			},
		}
	}

	instances := o.Instances
	if len(instances) == 0 {
		if raw := strings.TrimSpace(os.Getenv("CASSETE_TIDAL_INSTANCES")); raw != "" {
			for _, part := range strings.Split(raw, ",") {
				if u := strings.TrimRight(strings.TrimSpace(part), "/"); u != "" {
					instances = append(instances, u)
				}
			}
		}
	} else {
		cleaned := make([]string, 0, len(instances))
		for _, inst := range instances {
			if u := strings.TrimRight(strings.TrimSpace(inst), "/"); u != "" {
				cleaned = append(cleaned, u)
			}
		}
		instances = cleaned
	}

	p := &Provider{
		clientID:        firstNonEmpty(o.ClientID, os.Getenv("CASSETE_TIDAL_CLIENT_ID"), BrowserClientID),
		clientSecret:    firstNonEmpty(o.ClientSecret, os.Getenv("CASSETE_TIDAL_CLIENT_SECRET"), BrowserClientSecret),
		refreshToken:    firstNonEmpty(o.RefreshToken, os.Getenv("CASSETE_TIDAL_REFRESH_TOKEN")),
		countryCode:     firstNonEmpty(o.CountryCode, os.Getenv("CASSETE_TIDAL_COUNTRY"), DefaultCountryCode),
		quality:         firstNonEmpty(o.Quality, os.Getenv("CASSETE_TIDAL_QUALITY"), DefaultQuality),
		defaultQuery:    firstNonEmpty(o.DefaultQuery, os.Getenv("CASSETE_TIDAL_DEFAULT_QUERY"), DefaultQuery),
		authURL:         strings.TrimRight(firstNonEmpty(o.AuthURL, os.Getenv("CASSETE_TIDAL_AUTH_URL"), DefaultAuthURL), "/"),
		apiV1URL:        strings.TrimRight(firstNonEmpty(o.APIV1URL, os.Getenv("CASSETE_TIDAL_API_URL"), DefaultAPIV1URL), "/"),
		openAPIV2URL:    strings.TrimRight(firstNonEmpty(o.OpenAPIV2URL, os.Getenv("CASSETE_TIDAL_OPENAPI_URL"), DefaultOpenAPIV2URL), "/"),
		monochromeURL:   strings.TrimRight(firstNonEmpty(o.MonochromeURL, os.Getenv("CASSETE_MONOCHROME_URL"), DefaultMonochromeURL), "/"),
		instances:       instances,
		apiClient:       apiClient,
		streamClient:    streamClient,
		audioCache:      newAudioCache(firstNonEmpty(o.CacheDir, os.Getenv("CASSETE_TIDAL_CACHE_DIR")), streamClient),
		metaCache:       make(map[string]trackMeta),
		resolutionCache: make(map[string]string),
		streamCache:     make(map[string]cachedStream),
	}

	if tok := firstNonEmpty(o.Token, os.Getenv("CASSETE_TIDAL_TOKEN")); tok != "" {
		p.token = tok
		p.tokenExpiry = time.Now().Add(24 * time.Hour)
	}

	return p
}

func (p *Provider) Name() string { return "tidal" }

// Tracks returns the initial catalog of Tidal tracks (cached in memory).
// If the upstream network is unreachable, it returns an empty slice rather
// than failing the entire library listing.
func (p *Provider) Tracks(ctx context.Context) ([]library.Track, error) {
	p.cacheMu.RLock()
	if len(p.defaultTracks) > 0 && time.Now().Before(p.defaultExpiry) {
		out := make([]library.Track, len(p.defaultTracks))
		copy(out, p.defaultTracks)
		p.cacheMu.RUnlock()
		return out, nil
	}
	p.cacheMu.RUnlock()

	tracks, err := p.Search(ctx, p.defaultQuery)
	if err != nil {
		// Return stale cache if available, or empty list so other providers still load.
		p.cacheMu.RLock()
		defer p.cacheMu.RUnlock()
		if len(p.defaultTracks) > 0 {
			out := make([]library.Track, len(p.defaultTracks))
			copy(out, p.defaultTracks)
			return out, nil
		}
		return nil, nil
	}

	p.cacheMu.Lock()
	p.defaultTracks = tracks
	p.defaultExpiry = time.Now().Add(15 * time.Minute)
	p.cacheMu.Unlock()

	out := make([]library.Track, len(tracks))
	copy(out, tracks)
	return out, nil
}

// Search queries TIDAL (via HiFiClient, hifi-api failover, and Monochrome's
// TracksStreamerAPI fallback) for tracks matching query.
func (p *Provider) Search(ctx context.Context, query string) ([]library.Track, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return p.Tracks(ctx)
	}

	// 1. Primary: Native TIDAL v1 search via HiFiClient credentials.
	if metas, err := p.searchTidalV1(ctx, q, 25); err == nil && len(metas) > 0 {
		return p.cacheAndConvertMetas(metas), nil
	}

	// 2. Fallback: Configured hifi-api instances (/search/?s=...).
	if len(p.instances) > 0 {
		if metas, err := p.searchHiFiInstances(ctx, q); err == nil && len(metas) > 0 {
			return p.cacheAndConvertMetas(metas), nil
		}
	}

	// 3. Fallback: Monochrome TracksStreamerAPI (tracks.monochrome.st/search/tracks).
	metas, err := p.searchMonochromeTracks(ctx, q, 25)
	if err != nil {
		return nil, err
	}
	return p.cacheAndConvertMetas(metas), nil
}

// Open resolves a local track ID to an audio stream URL the way Monochrome
// does and opens the stream with Range support for seeking.
func (p *Provider) Open(ctx context.Context, localID, rangeHeader string) (*library.Stream, error) {
	localID = strings.TrimSpace(localID)
	if localID == "" {
		return nil, library.ErrNotFound
	}

	streamURL, err := p.resolveStreamURL(ctx, localID, false)
	if err != nil {
		return nil, err
	}

	st, err := p.openStreamURL(ctx, streamURL, rangeHeader)
	if err != nil {
		// If a cached stream URL expired, force re-resolution once.
		if refreshedURL, rErr := p.resolveStreamURL(ctx, localID, true); rErr == nil && refreshedURL != streamURL {
			return p.openStreamURL(ctx, refreshedURL, rangeHeader)
		}
		return nil, err
	}
	return st, nil
}

func (p *Provider) openStreamURL(ctx context.Context, streamURL, rangeHeader string) (*library.Stream, error) {
	return p.audioCache.open(ctx, streamURL, rangeHeader)
}

// resolveStreamURL follows Monochrome's stream resolution order:
//  1. Cached stream URL for this track + quality.
//  2. Direct Monochrome snowflake ID (tracks.monochrome.st/track/{id}).
//  3. Configured hifi-api instances (/trackManifests/ then /track/ manifest decoding)
//     or native TIDAL playbackinfo/trackManifests when full playback is available.
//  4. Monochrome TracksStreamerAPI resolution (ISRC exact match or fuzzy
//     title + artist + duration scoring against tracks.monochrome.st).
func (p *Provider) resolveStreamURL(ctx context.Context, localID string, forceRefresh bool) (string, error) {
	cacheKey := localID + ":" + p.quality
	if !forceRefresh {
		p.cacheMu.RLock()
		cached, ok := p.streamCache[cacheKey]
		p.cacheMu.RUnlock()
		if ok && time.Now().Before(cached.expiresAt) {
			return cached.url, nil
		}
	}

	// 1. Direct Monochrome snowflake ID or prefixed ID (tracks:... / mono:...).
	if cleanID, ok := extractMonochromeDirectID(localID); ok {
		u := p.monochromeStreamURL(cleanID)
		p.cacheStreamURL(cacheKey, u)
		return u, nil
	}

	var lastUpstreamErr error

	// 2. Try configured hifi-api streaming instances (LosslessAPI.getTrack).
	if len(p.instances) > 0 {
		u, err := p.resolveViaHiFiInstances(ctx, localID)
		if err == nil && u != "" {
			p.cacheStreamURL(cacheKey, u)
			return u, nil
		}
		if err != nil && !errors.Is(err, library.ErrNotFound) {
			lastUpstreamErr = err
		}
	}

	// 3. If a refresh token is configured (subscriber session), try native TIDAL full manifest.
	if p.refreshToken != "" {
		if u, err := p.resolveViaNativeTidalManifest(ctx, localID); err == nil && u != "" {
			p.cacheStreamURL(cacheKey, u)
			return u, nil
		}
	}

	// 4. Resolve via Monochrome's TracksStreamerAPI (tracks.monochrome.st) using
	// track metadata (ISRC / artist + title + duration scoring).
	if p.monochromeURL != "" {
		meta, err := p.getTrackMeta(ctx, localID)
		if err != nil {
			if errors.Is(err, library.ErrNotFound) {
				return "", err
			}
			lastUpstreamErr = err
		} else {
			u, err := p.resolveViaMonochromeStreamer(ctx, meta)
			if err == nil && u != "" {
				p.cacheStreamURL(cacheKey, u)
				return u, nil
			}
			if err != nil && !errors.Is(err, library.ErrNotFound) {
				lastUpstreamErr = err
			}
		}
	}

	// 5. Last-resort fallback: try native TIDAL manifest/playbackinfo even without
	// a refresh token if a direct URL is available.
	if u, err := p.resolveViaNativeTidalManifest(ctx, localID); err == nil && u != "" {
		p.cacheStreamURL(cacheKey, u)
		return u, nil
	}

	if lastUpstreamErr != nil {
		return "", lastUpstreamErr
	}
	return "", library.ErrNotFound
}

func (p *Provider) cacheStreamURL(key, streamURL string) {
	p.cacheMu.Lock()
	p.streamCache[key] = cachedStream{
		url:       streamURL,
		expiresAt: time.Now().Add(25 * time.Minute),
	}
	p.cacheMu.Unlock()
}

func (p *Provider) monochromeStreamURL(trackID string) string {
	return p.monochromeURL + "/track/" + url.PathEscape(trackID)
}

var snowflakeRe = regexp.MustCompile(`^\d{17,20}$`)

func extractMonochromeDirectID(id string) (string, bool) {
	for _, prefix := range []string{"tracks:track:", "tracks:", "mono:track:", "mono:"} {
		if strings.HasPrefix(id, prefix) {
			clean := strings.TrimPrefix(id, prefix)
			if clean != "" {
				return clean, true
			}
		}
	}
	if snowflakeRe.MatchString(id) {
		return id, true
	}
	return "", false
}

// ─── 1. HiFiClient: Native TIDAL OAuth & API v1 / OpenAPI v2 ─────────────────

type tokenResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int    `json:"expires_in"`
}

func (p *Provider) fetchAppToken(ctx context.Context, force bool) (string, error) {
	p.tokenMu.Lock()
	defer p.tokenMu.Unlock()

	if !force && p.token != "" && time.Now().Before(p.tokenExpiry) {
		return p.token, nil
	}

	form := url.Values{}
	form.Set("client_id", p.clientID)
	form.Set("client_secret", p.clientSecret)
	if p.refreshToken != "" {
		form.Set("refresh_token", p.refreshToken)
		form.Set("grant_type", "refresh_token")
		form.Set("scope", "r_usr+w_usr+w_sub")
	} else {
		form.Set("grant_type", "client_credentials")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.authURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	basic := base64.StdEncoding.EncodeToString([]byte(p.clientID + ":" + p.clientSecret))
	req.Header.Set("Authorization", "Basic "+basic)

	resp, err := p.apiClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("tidal oauth token: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return "", fmt.Errorf("tidal oauth token: status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var tok tokenResponse
	if err := json.NewDecoder(resp.Body).Decode(&tok); err != nil {
		return "", fmt.Errorf("tidal oauth decode: %w", err)
	}
	if tok.AccessToken == "" {
		return "", errors.New("tidal oauth: empty access_token")
	}

	expiresIn := tok.ExpiresIn
	if expiresIn <= 0 {
		expiresIn = 3600
	}
	p.token = tok.AccessToken
	p.tokenExpiry = time.Now().Add(time.Duration(expiresIn-60) * time.Second)
	return p.token, nil
}

func (p *Provider) fetchAuthenticated(ctx context.Context, targetURL string) (*http.Response, error) {
	for attempt := 0; attempt < 2; attempt++ {
		tok, err := p.fetchAppToken(ctx, attempt > 0)
		if err != nil {
			return nil, err
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		if strings.Contains(targetURL, "openapi.tidal.com") || strings.Contains(targetURL, "/trackManifests/") {
			req.Header.Set("Accept", "application/vnd.api+json, application/json;q=0.9, */*;q=0.8")
		} else {
			req.Header.Set("Accept", "application/json")
		}

		resp, err := p.apiClient.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			resp.Body.Close()
			continue
		}
		return resp, nil
	}
	return nil, errors.New("tidal auth: unauthorized after token refresh")
}

type tidalV1Artist struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

type tidalV1Album struct {
	ID    int64  `json:"id"`
	Title string `json:"title"`
	Cover string `json:"cover"`
}

type tidalV1Track struct {
	ID       int64           `json:"id"`
	Title    string          `json:"title"`
	Version  string          `json:"version"`
	Duration int             `json:"duration"`
	ISRC     string          `json:"isrc"`
	Artist   tidalV1Artist   `json:"artist"`
	Artists  []tidalV1Artist `json:"artists"`
	Album    tidalV1Album    `json:"album"`
}

// CoverURL formats a TIDAL cover UUID or full image URL into a 320x320 cover URL
// on resources.tidal.com, matching Monochrome's getCoverUrl() in js/api.js.
func CoverURL(id, size string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	if strings.HasPrefix(id, "http://") || strings.HasPrefix(id, "https://") {
		return id
	}
	if size == "" {
		size = "320"
	}
	formatted := strings.ReplaceAll(id, "-", "/")
	return fmt.Sprintf("https://resources.tidal.com/images/%s/%sx%s.jpg", formatted, size, size)
}

func (t tidalV1Track) toMeta() trackMeta {
	title := strings.TrimSpace(t.Title)
	version := strings.TrimSpace(t.Version)
	if title != "" && version != "" && !strings.Contains(strings.ToLower(title), strings.ToLower(version)) {
		title = title + " (" + version + ")"
	}
	var artists []string
	for _, a := range t.Artists {
		if name := strings.TrimSpace(a.Name); name != "" {
			artists = append(artists, name)
		}
	}
	primaryArtist := strings.TrimSpace(t.Artist.Name)
	if primaryArtist == "" && len(artists) > 0 {
		primaryArtist = artists[0]
	}
	if len(artists) == 0 && primaryArtist != "" {
		artists = []string{primaryArtist}
	}
	artistID := ""
	if t.Artist.ID != 0 {
		artistID = strconv.FormatInt(t.Artist.ID, 10)
	} else if len(t.Artists) > 0 && t.Artists[0].ID != 0 {
		artistID = strconv.FormatInt(t.Artists[0].ID, 10)
	}
	albumID := ""
	if t.Album.ID != 0 {
		albumID = strconv.FormatInt(t.Album.ID, 10)
	}
	return trackMeta{
		ID:       strconv.FormatInt(t.ID, 10),
		Title:    title,
		Artist:   primaryArtist,
		ArtistID: artistID,
		Artists:  artists,
		Album:    strings.TrimSpace(t.Album.Title),
		AlbumID:  albumID,
		Duration: t.Duration,
		Cover:    CoverURL(t.Album.Cover, "320"),
		ISRC:     strings.TrimSpace(t.ISRC),
	}
}

func (p *Provider) searchTidalV1(ctx context.Context, query string, limit int) ([]trackMeta, error) {
	u, err := url.Parse(p.apiV1URL + "/search/tracks")
	if err != nil {
		return nil, err
	}
	qp := u.Query()
	qp.Set("query", query)
	qp.Set("limit", strconv.Itoa(limit))
	qp.Set("offset", "0")
	qp.Set("countryCode", p.countryCode)
	u.RawQuery = qp.Encode()

	resp, err := p.fetchAuthenticated(ctx, u.String())
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("tidal search: status %d", resp.StatusCode)
	}

	var payload struct {
		Items []tidalV1Track `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}

	out := make([]trackMeta, 0, len(payload.Items))
	for _, item := range payload.Items {
		if item.ID == 0 || item.Title == "" {
			continue
		}
		out = append(out, item.toMeta())
	}
	return out, nil
}

func (p *Provider) getTrackMeta(ctx context.Context, localID string) (trackMeta, error) {
	p.cacheMu.RLock()
	if m, ok := p.metaCache[localID]; ok && m.Title != "" {
		p.cacheMu.RUnlock()
		return m, nil
	}
	p.cacheMu.RUnlock()

	// 1. Try native TIDAL v1 /tracks/{id}.
	u := fmt.Sprintf("%s/tracks/%s/?countryCode=%s", p.apiV1URL, url.PathEscape(localID), url.QueryEscape(p.countryCode))
	if resp, err := p.fetchAuthenticated(ctx, u); err == nil {
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			return trackMeta{}, library.ErrNotFound
		}
		if resp.StatusCode == http.StatusOK {
			var t tidalV1Track
			if err := json.NewDecoder(resp.Body).Decode(&t); err == nil && t.ID != 0 {
				m := t.toMeta()
				p.cacheMeta(m)
				return m, nil
			}
		}
	}

	// 2. Fallback: Try configured hifi-api instances (/info/?id=...).
	if len(p.instances) > 0 {
		if body, err := p.fetchFromInstances(ctx, "/info/?id="+url.QueryEscape(localID)); err == nil {
			if m, ok := parseHiFiInfoMeta(body); ok {
				p.cacheMeta(m)
				return m, nil
			}
		}
	}

	return trackMeta{}, library.ErrNotFound
}

func parseHiFiInfoMeta(raw []byte) (trackMeta, bool) {
	var env struct {
		Data tidalV1Track `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err == nil && env.Data.ID != 0 {
		return env.Data.toMeta(), true
	}
	var direct tidalV1Track
	if err := json.Unmarshal(raw, &direct); err == nil && direct.ID != 0 {
		return direct.toMeta(), true
	}
	return trackMeta{}, false
}

func (p *Provider) cacheMeta(m trackMeta) {
	if m.ID == "" {
		return
	}
	p.cacheMu.Lock()
	p.metaCache[m.ID] = m
	p.cacheMu.Unlock()
}

func (p *Provider) cacheAndConvertMetas(metas []trackMeta) []library.Track {
	p.cacheMu.Lock()
	for _, m := range metas {
		if m.ID != "" {
			p.metaCache[m.ID] = m
		}
	}
	p.cacheMu.Unlock()

	tracks := make([]library.Track, 0, len(metas))
	for _, m := range metas {
		album := m.Album
		if album == "" {
			album = m.Title
		}
		tracks = append(tracks, library.Track{
			ID:       m.ID,
			Title:    m.Title,
			Artist:   m.Artist,
			ArtistID: m.ArtistID,
			Album:    album,
			AlbumID:  m.AlbumID,
			Duration: m.Duration,
			Cover:    m.Cover,
		})
	}
	return tracks
}

// ─── 2. LosslessAPI: hifi-api Failover & Manifest Extraction ─────────────────

func (p *Provider) fetchFromInstances(ctx context.Context, relativePath string) ([]byte, error) {
	if len(p.instances) == 0 {
		return nil, errors.New("no hifi-api instances configured")
	}
	if !strings.HasPrefix(relativePath, "/") {
		relativePath = "/" + relativePath
	}

	maxAttempts := len(p.instances) * 2
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		base := p.instances[attempt%len(p.instances)]
		targetURL := base + relativePath

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			lastErr = err
			continue
		}
		req.Header.Set("Accept", "application/json")

		resp, err := p.apiClient.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			continue
		}

		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 || resp.StatusCode == http.StatusUnauthorized {
			lastErr = fmt.Errorf("instance %s returned %d", base, resp.StatusCode)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("instance %s returned %d", base, resp.StatusCode)
			continue
		}
		return body, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("all hifi-api instances failed for %s", relativePath)
}

func (p *Provider) searchHiFiInstances(ctx context.Context, query string) ([]trackMeta, error) {
	body, err := p.fetchFromInstances(ctx, "/search/?s="+url.QueryEscape(query))
	if err != nil {
		return nil, err
	}

	// hifi-api responses may nest tracks under data.items, tracks.items, or items.
	var generic any
	if err := json.Unmarshal(body, &generic); err != nil {
		return nil, err
	}
	itemsRaw := findItemsSlice(generic)
	if len(itemsRaw) == 0 {
		return nil, errors.New("no track items in hifi-api search response")
	}

	rawBytes, err := json.Marshal(itemsRaw)
	if err != nil {
		return nil, err
	}
	var tracks []tidalV1Track
	if err := json.Unmarshal(rawBytes, &tracks); err != nil {
		return nil, err
	}

	out := make([]trackMeta, 0, len(tracks))
	for _, t := range tracks {
		if t.ID != 0 && t.Title != "" {
			out = append(out, t.toMeta())
		}
	}
	return out, nil
}

func findItemsSlice(v any) []any {
	switch val := v.(type) {
	case map[string]any:
		if items, ok := val["items"].([]any); ok {
			return items
		}
		for _, k := range []string{"tracks", "data"} {
			if sub, ok := val[k]; ok {
				if found := findItemsSlice(sub); len(found) > 0 {
					return found
				}
			}
		}
		for _, sub := range val {
			if found := findItemsSlice(sub); len(found) > 0 {
				return found
			}
		}
	case []any:
		for _, sub := range val {
			if found := findItemsSlice(sub); len(found) > 0 {
				return found
			}
		}
	}
	return nil
}

func getTrackManifestFormats(quality string) []string {
	switch strings.ToUpper(strings.TrimSpace(quality)) {
	case "DOLBY_ATMOS_EAC3_HIGH", "DOLBY_ATMOS_EAC3_LOW":
		return []string{"EAC3_JOC"}
	case "HI_RES_LOSSLESS":
		return []string{"FLAC_HIRES"}
	case "LOSSLESS":
		return []string{"FLAC"}
	case "HIGH":
		return []string{"AACLC"}
	case "LOW":
		return []string{"HEAACV1"}
	default:
		return []string{"FLAC"}
	}
}

func (p *Provider) resolveViaHiFiInstances(ctx context.Context, localID string) (string, error) {
	// 1. Try /trackManifests/?id=...&quality=...&adaptive=false&formats=...
	qp := url.Values{}
	qp.Set("id", localID)
	qp.Set("quality", p.quality)
	qp.Set("adaptive", "false")
	for _, f := range getTrackManifestFormats(p.quality) {
		qp.Add("formats", f)
	}
	if body, err := p.fetchFromInstances(ctx, "/trackManifests/?"+qp.Encode()); err == nil {
		if u, err := p.extractFromTrackManifestResponse(ctx, body); err == nil && u != "" {
			return u, nil
		}
	}

	// 2. Fallback to /track/?id=...&quality=...
	tqp := url.Values{}
	tqp.Set("id", localID)
	tqp.Set("quality", p.quality)
	body, err := p.fetchFromInstances(ctx, "/track/?"+tqp.Encode())
	if err != nil {
		return "", err
	}
	return ExtractStreamURLFromTrackResponse(body)
}

func (p *Provider) resolveViaNativeTidalManifest(ctx context.Context, localID string) (string, error) {
	// 1. Try v1 /tracks/{id}/playbackinfo.
	u, err := url.Parse(fmt.Sprintf("%s/tracks/%s/playbackinfo", p.apiV1URL, url.PathEscape(localID)))
	if err == nil {
		qp := u.Query()
		qp.Set("audioquality", p.quality)
		qp.Set("playbackmode", "STREAM")
		qp.Set("assetpresentation", "FULL")
		qp.Set("countryCode", p.countryCode)
		qp.Set("immersiveAudio", "false")
		u.RawQuery = qp.Encode()

		if resp, err := p.fetchAuthenticated(ctx, u.String()); err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var pb struct {
					AssetPresentation string `json:"assetPresentation"`
					Manifest          string `json:"manifest"`
				}
				if json.Unmarshal(body, &pb) == nil && pb.AssetPresentation == "FULL" && pb.Manifest != "" {
					if streamURL := ExtractStreamURLFromManifest(pb.Manifest); streamURL != "" {
						return streamURL, nil
					}
				}
			}
		}
	}

	// 2. Try v2 OpenAPI /trackManifests/{id}.
	mu, err := url.Parse(fmt.Sprintf("%s/trackManifests/%s", p.openAPIV2URL, url.PathEscape(localID)))
	if err != nil {
		return "", err
	}
	qp := mu.Query()
	qp.Set("adaptive", "false")
	qp.Set("manifestType", "MPEG_DASH")
	qp.Set("uriScheme", "HTTPS")
	qp.Set("usage", "PLAYBACK")
	for _, f := range getTrackManifestFormats(p.quality) {
		qp.Add("formats", f)
	}
	mu.RawQuery = qp.Encode()

	resp, err := p.fetchAuthenticated(ctx, mu.String())
	if err != nil {
		return "", err
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("tidal trackManifests: status %d", resp.StatusCode)
	}
	return p.extractFromTrackManifestResponse(ctx, body)
}

func (p *Provider) extractFromTrackManifestResponse(ctx context.Context, body []byte) (string, error) {
	// Unwrap data.data or data -> attributes.uri (Monochrome's normalizeTrackManifestResponse).
	var env struct {
		Data struct {
			Attributes *struct {
				URI               string `json:"uri"`
				TrackPresentation string `json:"trackPresentation"`
			} `json:"attributes"`
			Data *struct {
				Attributes *struct {
					URI               string `json:"uri"`
					TrackPresentation string `json:"trackPresentation"`
				} `json:"attributes"`
			} `json:"data"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return "", err
	}
	attr := env.Data.Attributes
	if attr == nil && env.Data.Data != nil {
		attr = env.Data.Data.Attributes
	}
	if attr == nil || attr.URI == "" {
		return "", errors.New("malformed trackManifests response: missing attributes.uri")
	}
	if strings.EqualFold(attr.TrackPresentation, "PREVIEW") && p.monochromeURL != "" {
		return "", errors.New("trackManifests returned PREVIEW presentation")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, attr.URI, nil)
	if err != nil {
		return "", err
	}
	resp, err := p.apiClient.Do(req)
	if err != nil {
		return "", err
	}
	manifestBytes, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("signed manifest status %d", resp.StatusCode)
	}

	streamURL := ExtractStreamURLFromManifest(string(manifestBytes))
	if streamURL == "" {
		return "", errors.New("could not extract stream URL from signed manifest")
	}
	return streamURL, nil
}

// ExtractStreamURLFromTrackResponse parses a hifi-api /track/ response (which
// may be a single object, a {version, data} envelope, or an array of entries
// containing OriginalTrackUrl or manifest) and returns the best audio URL.
func ExtractStreamURLFromTrackResponse(raw []byte) (string, error) {
	var generic any
	if err := json.Unmarshal(raw, &generic); err != nil {
		return "", err
	}

	if m, ok := generic.(map[string]any); ok {
		if data, hasData := m["data"]; hasData {
			generic = data
		}
	}

	var entries []map[string]any
	switch val := generic.(type) {
	case []any:
		for _, item := range val {
			if obj, ok := item.(map[string]any); ok {
				entries = append(entries, obj)
			}
		}
	case map[string]any:
		entries = []map[string]any{val}
	}

	for _, entry := range entries {
		if u, ok := entry["OriginalTrackUrl"].(string); ok && strings.TrimSpace(u) != "" {
			return strings.TrimSpace(u), nil
		}
		if u, ok := entry["originalTrackUrl"].(string); ok && strings.TrimSpace(u) != "" {
			return strings.TrimSpace(u), nil
		}
	}
	for _, entry := range entries {
		if man, ok := entry["manifest"].(string); ok && man != "" {
			if u := ExtractStreamURLFromManifest(man); u != "" {
				return u, nil
			}
		}
	}

	return "", errors.New("could not extract stream URL from track response")
}

var (
	priorityKeywords = []string{"flac", "lossless", "hi-res", "high"}
	rawURLRe         = regexp.MustCompile(`https?://[\w\-.~:?#\[@!$&'()*+,;=%/]+`)
	mpdBaseURLRe     = regexp.MustCompile(`<BaseURL>([^<]+)</BaseURL>`)
)

// ExtractStreamURLFromManifest mirrors Monochrome's extractStreamUrlFromManifest
// in js/api.js: decodes a base64 or raw manifest (JSON with urls array, MPD XML
// with BaseURL, or embedded URL) and selects the highest-priority stream URL.
func ExtractStreamURLFromManifest(manifest string) string {
	manifest = strings.TrimSpace(manifest)
	if manifest == "" {
		return ""
	}

	decoded := manifest
	if b, err := base64.StdEncoding.DecodeString(manifest); err == nil && len(b) > 0 {
		decoded = string(b)
	} else if b, err := base64.RawStdEncoding.DecodeString(manifest); err == nil && len(b) > 0 {
		decoded = string(b)
	}

	// 1. Try JSON manifest: {"mimeType":"audio/flac","codecs":"flac","urls":["https://..."]}
	var parsed struct {
		URLs []string `json:"urls"`
	}
	if err := json.Unmarshal([]byte(decoded), &parsed); err == nil && len(parsed.URLs) > 0 {
		return pickBestStreamURL(parsed.URLs)
	}

	// 2. If it's a DASH MPD with a single BaseURL (non-segmented), extract BaseURL.
	if strings.Contains(decoded, "<MPD") {
		if m := mpdBaseURLRe.FindStringSubmatch(decoded); len(m) == 2 {
			return htmlUnescapeAmp(strings.TrimSpace(m[1]))
		}
		return ""
	}

	// 3. Fallback: match raw URL in decoded manifest text.
	if match := rawURLRe.FindString(decoded); match != "" {
		return htmlUnescapeAmp(match)
	}
	return ""
}

func htmlUnescapeAmp(s string) string {
	return strings.ReplaceAll(s, "&amp;", "&")
}

func pickBestStreamURL(urls []string) string {
	if len(urls) == 0 {
		return ""
	}
	sorted := make([]string, len(urls))
	copy(sorted, urls)

	scoreOf := func(u string) int {
		low := strings.ToLower(u)
		for i, kw := range priorityKeywords {
			if strings.Contains(low, kw) {
				return i
			}
		}
		return 999
	}

	sort.SliceStable(sorted, func(i, j int) bool {
		return scoreOf(sorted[i]) < scoreOf(sorted[j])
	})
	return sorted[0]
}

// ─── 3. TracksStreamerAPI: Monochrome Stream Resolution (tracks.monochrome.st) ─

type monochromeTrackItem struct {
	ID           string   `json:"id"`
	TrackID      string   `json:"trackId"`
	RecordingID  string   `json:"recordingId"`
	Title        string   `json:"title"`
	ArtistIDs    []string `json:"artistIds"`
	ArtistNames  []string `json:"artistNames"`
	ReleaseID    string   `json:"releaseId"`
	AlbumTitle   string   `json:"albumTitle"`
	ReleaseTitle string   `json:"releaseTitle"`
	Artwork      string   `json:"artwork"`
	Cover        string   `json:"cover"`
	Duration     int      `json:"duration"` // ms if > 1000, else seconds
	ISRC         string   `json:"isrc"`
	Playable     *bool    `json:"playable"`
}

func (m monochromeTrackItem) canonicalID() string {
	if m.TrackID != "" {
		return m.TrackID
	}
	return m.ID
}

func (m monochromeTrackItem) durationSeconds() int {
	if m.Duration > 1000 {
		return int(math.Round(float64(m.Duration) / 1000.0))
	}
	return m.Duration
}

func (m monochromeTrackItem) toMeta() trackMeta {
	artist := "Unknown Artist"
	if len(m.ArtistNames) > 0 && strings.TrimSpace(m.ArtistNames[0]) != "" {
		artist = strings.TrimSpace(m.ArtistNames[0])
	}
	artistID := ""
	if len(m.ArtistIDs) > 0 && strings.TrimSpace(m.ArtistIDs[0]) != "" {
		artistID = "mono:" + strings.TrimSpace(m.ArtistIDs[0])
	}
	albumID := ""
	if strings.TrimSpace(m.ReleaseID) != "" {
		albumID = "mono:" + strings.TrimSpace(m.ReleaseID)
	}
	album := firstNonEmpty(strings.TrimSpace(m.AlbumTitle), strings.TrimSpace(m.ReleaseTitle))
	return trackMeta{
		ID:       m.canonicalID(),
		Title:    strings.TrimSpace(m.Title),
		Artist:   artist,
		ArtistID: artistID,
		Artists:  m.ArtistNames,
		Album:    album,
		AlbumID:  albumID,
		Duration: m.durationSeconds(),
		Cover:    CoverURL(firstNonEmpty(m.Artwork, m.Cover), "320"),
		ISRC:     strings.TrimSpace(m.ISRC),
	}
}

func (p *Provider) searchMonochromeTracks(ctx context.Context, query string, limit int) ([]trackMeta, error) {
	items, err := p.queryMonochromeSearchTracks(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	out := make([]trackMeta, 0, len(items))
	for _, item := range items {
		if item.Playable != nil && !*item.Playable {
			continue
		}
		m := item.toMeta()
		if m.ID != "" && m.Title != "" {
			out = append(out, m)
		}
	}
	return out, nil
}

func (p *Provider) queryMonochromeSearchTracks(ctx context.Context, query string, limit int) ([]monochromeTrackItem, error) {
	if p.monochromeURL == "" {
		return nil, errors.New("monochrome streamer URL not configured")
	}
	u, err := url.Parse(p.monochromeURL + "/search/tracks")
	if err != nil {
		return nil, err
	}
	qp := u.Query()
	qp.Set("q", query)
	qp.Set("limit", strconv.Itoa(limit))
	u.RawQuery = qp.Encode()

	var lastErr error
	for attempt := 0; attempt <= 3; attempt++ {
		if attempt > 0 {
			if err := sleepContext(ctx, time.Duration(300*attempt)*time.Millisecond); err != nil {
				return nil, err
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")

		resp, err := p.apiClient.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			continue
		}

		if (resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout) && attempt < 3 {
			resp.Body.Close()
			lastErr = fmt.Errorf("monochrome search status %d", resp.StatusCode)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return nil, fmt.Errorf("monochrome search status %d", resp.StatusCode)
		}

		var payload struct {
			Tracks []monochromeTrackItem `json:"tracks"`
		}
		err = json.NewDecoder(resp.Body).Decode(&payload)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		return payload.Tracks, nil
	}
	return nil, lastErr
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// resolveViaMonochromeStreamer mirrors TracksStreamerAPI.resolveTrackStream in
// Monochrome's js/tracks-api.js.
func (p *Provider) resolveViaMonochromeStreamer(ctx context.Context, target trackMeta) (string, error) {
	if id, ok := extractMonochromeDirectID(target.ID); ok {
		return p.monochromeStreamURL(id), nil
	}

	resKey := fmt.Sprintf("%s::%s::%s::%s", target.Artist, target.Title, target.ISRC, target.ID)
	p.cacheMu.RLock()
	if cachedID, ok := p.resolutionCache[resKey]; ok {
		p.cacheMu.RUnlock()
		if cachedID == "" {
			return "", library.ErrNotFound
		}
		return p.monochromeStreamURL(cachedID), nil
	}
	p.cacheMu.RUnlock()

	if strings.TrimSpace(target.Title) == "" {
		return "", library.ErrNotFound
	}
	searchQuery := strings.TrimSpace(target.Artist + " " + target.Title)
	if searchQuery == "" {
		return "", library.ErrNotFound
	}

	candidates, err := p.queryMonochromeSearchTracks(ctx, searchQuery, 6)
	if err != nil {
		return "", err
	}

	var (
		bestID    string
		bestScore int
	)
	for _, cand := range candidates {
		score := ScoreTrackCandidate(cand.toMeta(), target)
		if score > bestScore {
			bestScore = score
			bestID = cand.canonicalID()
		}
	}

	// Minimum match threshold 85 (or exact ISRC 200), matching Monochrome's resolveTrackStream.
	if bestID != "" && bestScore >= 85 {
		p.cacheMu.Lock()
		p.resolutionCache[resKey] = bestID
		p.cacheMu.Unlock()
		return p.monochromeStreamURL(bestID), nil
	}

	p.cacheMu.Lock()
	p.resolutionCache[resKey] = ""
	p.cacheMu.Unlock()
	return "", library.ErrNotFound
}

var (
	featRe    = regexp.MustCompile(`(?i)\b(feat|featuring|ft)\.?\s+.*$`)
	bracketRe = regexp.MustCompile(`[\(\[\{].*?[\)\]\}]`)
)

// CleanString normalizes a title or artist string for fuzzy matching, mirroring
// cleanString() in Monochrome's js/tracks-api.js.
func CleanString(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = featRe.ReplaceAllString(s, "")
	s = bracketRe.ReplaceAllString(s, "")

	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			b.WriteRune(r)
		} else if unicode.IsLetter(r) || unicode.IsDigit(r) {
			if ascii := foldRuneToASCII(r); ascii != 0 {
				b.WriteByte(ascii)
			}
		}
	}
	return b.String()
}

func foldRuneToASCII(r rune) byte {
	switch r {
	case 'à', 'á', 'â', 'ã', 'ä', 'å', 'ā', 'ă', 'ą':
		return 'a'
	case 'ç', 'ć', 'č', 'ĉ', 'ċ':
		return 'c'
	case 'ď', 'đ':
		return 'd'
	case 'è', 'é', 'ê', 'ë', 'ē', 'ĕ', 'ė', 'ę', 'ě':
		return 'e'
	case 'ĝ', 'ğ', 'ġ', 'ģ':
		return 'g'
	case 'ĥ', 'ħ':
		return 'h'
	case 'ì', 'í', 'î', 'ï', 'ĩ', 'ī', 'ĭ', 'į', 'ı':
		return 'i'
	case 'ĵ':
		return 'j'
	case 'ķ':
		return 'k'
	case 'ĺ', 'ļ', 'ľ', 'ŀ', 'ł':
		return 'l'
	case 'ñ', 'ń', 'ņ', 'ň', 'ŉ':
		return 'n'
	case 'ò', 'ó', 'ô', 'õ', 'ö', 'ø', 'ō', 'ŏ', 'ő':
		return 'o'
	case 'ŕ', 'ŗ', 'ř':
		return 'r'
	case 'ś', 'ŝ', 'ş', 'š', 'ș':
		return 's'
	case 'ţ', 'ť', 'ŧ', 'ț':
		return 't'
	case 'ù', 'ú', 'û', 'ü', 'ũ', 'ū', 'ŭ', 'ů', 'ű', 'ų':
		return 'u'
	case 'ŵ':
		return 'w'
	case 'ý', 'ÿ', 'ŷ':
		return 'y'
	case 'ź', 'ż', 'ž':
		return 'z'
	default:
		return 0
	}
}

// ScoreTrackCandidate scores a candidate track against a target track for
// streaming resolution, mirroring scoreTrackCandidate() in Monochrome's
// js/tracks-api.js:
//   - Exact ISRC match: 200
//   - Exact cleaned title match: +100 (or substring match: +65)
//   - Cleaned artist match: +50
//   - Duration within 3s: +25 (or within 7s: +10)
func ScoreTrackCandidate(candidate, target trackMeta) int {
	targetISRC := strings.ToLower(strings.TrimSpace(target.ISRC))
	candISRC := strings.ToLower(strings.TrimSpace(candidate.ISRC))
	if targetISRC != "" && candISRC != "" && targetISRC == candISRC {
		return 200
	}

	score := 0
	targetTitle := CleanString(target.Title)
	candTitle := CleanString(candidate.Title)
	if targetTitle != "" && candTitle != "" {
		if targetTitle == candTitle {
			score += 100
		} else if strings.Contains(targetTitle, candTitle) || strings.Contains(candTitle, targetTitle) {
			score += 65
		}
	}

	targetArtist := CleanString(target.Artist)
	if targetArtist == "" && len(target.Artists) > 0 {
		targetArtist = CleanString(target.Artists[0])
	}
	if targetArtist != "" {
		candArtists := candidate.Artists
		if len(candArtists) == 0 && candidate.Artist != "" {
			candArtists = []string{candidate.Artist}
		}
		for _, ca := range candArtists {
			cName := CleanString(ca)
			if cName == "" {
				continue
			}
			if cName == targetArtist || strings.Contains(cName, targetArtist) || strings.Contains(targetArtist, cName) {
				score += 50
				break
			}
		}
	}

	targetDur := normalizeDurationSeconds(target.Duration)
	candDur := normalizeDurationSeconds(candidate.Duration)
	if targetDur > 0 && candDur > 0 {
		diff := targetDur - candDur
		if diff < 0 {
			diff = -diff
		}
		if diff <= 3 {
			score += 25
		} else if diff <= 7 {
			score += 10
		}
	}

	return score
}

func normalizeDurationSeconds(d int) int {
	if d > 1000 {
		return int(math.Round(float64(d) / 1000.0))
	}
	return d
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
