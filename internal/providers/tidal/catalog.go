package tidal

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/cassete/cassete/server/internal/library"
)

type tidalV1ArtistProfile struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Picture    string `json:"picture"`
	Popularity int    `json:"popularity"`
}

type tidalV1AlbumItem struct {
	ID             int64           `json:"id"`
	Title          string          `json:"title"`
	Cover          string          `json:"cover"`
	ReleaseDate    string          `json:"releaseDate"`
	NumberOfTracks int             `json:"numberOfTracks"`
	Type           string          `json:"type"`
	Explicit       bool            `json:"explicit"`
	Artist         tidalV1Artist   `json:"artist"`
	Artists        []tidalV1Artist `json:"artists"`
}

func (a tidalV1AlbumItem) toLibraryAlbum(fallbackArtist, fallbackArtistID, coverSize string) library.Album {
	artist := strings.TrimSpace(a.Artist.Name)
	artistID := ""
	if a.Artist.ID != 0 {
		artistID = strconv.FormatInt(a.Artist.ID, 10)
	}
	if artist == "" && len(a.Artists) > 0 {
		artist = strings.TrimSpace(a.Artists[0].Name)
		if a.Artists[0].ID != 0 {
			artistID = strconv.FormatInt(a.Artists[0].ID, 10)
		}
	}
	if artist == "" {
		artist = fallbackArtist
	}
	if artistID == "" {
		artistID = fallbackArtistID
	}
	relType := strings.ToUpper(strings.TrimSpace(a.Type))
	if relType == "" {
		relType = "ALBUM"
	}
	return library.Album{
		ID:          strconv.FormatInt(a.ID, 10),
		Title:       strings.TrimSpace(a.Title),
		Artist:      artist,
		ArtistID:    artistID,
		ReleaseDate: strings.TrimSpace(a.ReleaseDate),
		TrackCount:  a.NumberOfTracks,
		Type:        relType,
		Cover:       CoverURL(a.Cover, coverSize),
	}
}

// Artist fetches an artist's profile, popular tracks, studio albums, and
// singles/EPs from TIDAL v1 (or tracks.monochrome.st for mono: IDs).
func (p *Provider) Artist(ctx context.Context, localID string) (*library.Artist, error) {
	localID = strings.TrimSpace(localID)
	if localID == "" {
		return nil, library.ErrNotFound
	}
	if cleanID, ok := extractMonochromeDirectID(localID); ok {
		return p.fetchMonochromeArtist(ctx, cleanID)
	}

	var (
		profile    tidalV1ArtistProfile
		profileErr error
		topMetas   []trackMeta
		rawAlbums  []tidalV1AlbumItem
		rawSingles []tidalV1AlbumItem
		wg         sync.WaitGroup
	)

	wg.Add(4)
	go func() {
		defer wg.Done()
		u := fmt.Sprintf("%s/artists/%s?countryCode=%s", p.apiV1URL, url.PathEscape(localID), url.QueryEscape(p.countryCode))
		resp, err := p.fetchAuthenticated(ctx, u)
		if err != nil {
			profileErr = err
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			profileErr = library.ErrNotFound
			return
		}
		if resp.StatusCode != http.StatusOK {
			profileErr = fmt.Errorf("tidal artist: status %d", resp.StatusCode)
			return
		}
		if err := json.NewDecoder(resp.Body).Decode(&profile); err != nil {
			profileErr = err
		}
	}()

	go func() {
		defer wg.Done()
		u := fmt.Sprintf("%s/artists/%s/toptracks?countryCode=%s&limit=10", p.apiV1URL, url.PathEscape(localID), url.QueryEscape(p.countryCode))
		resp, err := p.fetchAuthenticated(ctx, u)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return
		}
		var payload struct {
			Items []tidalV1Track `json:"items"`
		}
		if json.NewDecoder(resp.Body).Decode(&payload) == nil {
			for _, item := range payload.Items {
				if item.ID != 0 && item.Title != "" {
					topMetas = append(topMetas, item.toMeta())
				}
			}
		}
	}()

	go func() {
		defer wg.Done()
		u := fmt.Sprintf("%s/artists/%s/albums?countryCode=%s&limit=30", p.apiV1URL, url.PathEscape(localID), url.QueryEscape(p.countryCode))
		resp, err := p.fetchAuthenticated(ctx, u)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return
		}
		var payload struct {
			Items []tidalV1AlbumItem `json:"items"`
		}
		if json.NewDecoder(resp.Body).Decode(&payload) == nil {
			rawAlbums = payload.Items
		}
	}()

	go func() {
		defer wg.Done()
		u := fmt.Sprintf("%s/artists/%s/albums?countryCode=%s&filter=EPSANDSINGLES&limit=20", p.apiV1URL, url.PathEscape(localID), url.QueryEscape(p.countryCode))
		resp, err := p.fetchAuthenticated(ctx, u)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return
		}
		var payload struct {
			Items []tidalV1AlbumItem `json:"items"`
		}
		if json.NewDecoder(resp.Body).Decode(&payload) == nil {
			rawSingles = payload.Items
		}
	}()

	wg.Wait()
	if profileErr != nil {
		return nil, profileErr
	}
	if profile.ID == 0 && profile.Name == "" {
		return nil, library.ErrNotFound
	}

	idStr := strconv.FormatInt(profile.ID, 10)
	if idStr == "0" {
		idStr = localID
	}

	popular := p.cacheAndConvertMetas(topMetas)
	albums := dedupeAndSortAlbums(rawAlbums, profile.Name, idStr)
	singles := dedupeAndSortAlbums(rawSingles, profile.Name, idStr)

	picture := CoverURL(profile.Picture, "750")
	if picture == "" && len(albums) > 0 {
		picture = albums[0].Cover
	}

	return &library.Artist{
		ID:            idStr,
		Name:          strings.TrimSpace(profile.Name),
		Picture:       picture,
		Popularity:    profile.Popularity,
		PopularTracks: popular,
		Albums:        albums,
		Singles:       singles,
	}, nil
}

// Album fetches an album's metadata and full tracklist from TIDAL v1
// (or tracks.monochrome.st for mono: release IDs).
func (p *Provider) Album(ctx context.Context, localID string) (*library.AlbumDetail, error) {
	localID = strings.TrimSpace(localID)
	if localID == "" {
		return nil, library.ErrNotFound
	}
	if cleanID, ok := extractMonochromeDirectID(localID); ok {
		return p.fetchMonochromeAlbum(ctx, cleanID)
	}

	var (
		albumItem tidalV1AlbumItem
		albumErr  error
		rawTracks []tidalV1Track
		tracksErr error
		wg        sync.WaitGroup
	)

	wg.Add(2)
	go func() {
		defer wg.Done()
		u := fmt.Sprintf("%s/albums/%s?countryCode=%s", p.apiV1URL, url.PathEscape(localID), url.QueryEscape(p.countryCode))
		resp, err := p.fetchAuthenticated(ctx, u)
		if err != nil {
			albumErr = err
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			albumErr = library.ErrNotFound
			return
		}
		if resp.StatusCode != http.StatusOK {
			albumErr = fmt.Errorf("tidal album: status %d", resp.StatusCode)
			return
		}
		if err := json.NewDecoder(resp.Body).Decode(&albumItem); err != nil {
			albumErr = err
		}
	}()

	go func() {
		defer wg.Done()
		u := fmt.Sprintf("%s/albums/%s/tracks?countryCode=%s&limit=100", p.apiV1URL, url.PathEscape(localID), url.QueryEscape(p.countryCode))
		resp, err := p.fetchAuthenticated(ctx, u)
		if err != nil {
			tracksErr = err
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			tracksErr = library.ErrNotFound
			return
		}
		if resp.StatusCode != http.StatusOK {
			tracksErr = fmt.Errorf("tidal album tracks: status %d", resp.StatusCode)
			return
		}
		var payload struct {
			Items []tidalV1Track `json:"items"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
			tracksErr = err
			return
		}
		rawTracks = payload.Items
	}()

	wg.Wait()
	if albumErr != nil {
		return nil, albumErr
	}
	if tracksErr != nil && len(rawTracks) == 0 {
		return nil, tracksErr
	}

	alb := albumItem.toLibraryAlbum("", "", "640")
	albCoverSmall := CoverURL(albumItem.Cover, "320")

	metas := make([]trackMeta, 0, len(rawTracks))
	for _, rt := range rawTracks {
		if rt.ID == 0 || rt.Title == "" {
			continue
		}
		m := rt.toMeta()
		if m.Cover == "" {
			m.Cover = albCoverSmall
		}
		if m.Album == "" {
			m.Album = alb.Title
		}
		if m.AlbumID == "" {
			m.AlbumID = alb.ID
		}
		if m.Artist == "" {
			m.Artist = alb.Artist
		}
		if m.ArtistID == "" {
			m.ArtistID = alb.ArtistID
		}
		metas = append(metas, m)
	}

	tracks := p.cacheAndConvertMetas(metas)
	if alb.TrackCount == 0 {
		alb.TrackCount = len(tracks)
	}

	return &library.AlbumDetail{
		Album:  alb,
		Tracks: tracks,
	}, nil
}

// dedupeAndSortAlbums mirrors Monochrome's deduplicateAlbums (by title +
// track count, preferring explicit versions) and sorts newest-first.
func dedupeAndSortAlbums(items []tidalV1AlbumItem, artistName, artistID string) []library.Album {
	type key struct {
		title string
		count int
	}
	unique := make(map[key]tidalV1AlbumItem, len(items))
	for _, item := range items {
		if item.ID == 0 || strings.TrimSpace(item.Title) == "" {
			continue
		}
		k := key{
			title: strings.ToLower(strings.TrimSpace(item.Title)),
			count: item.NumberOfTracks,
		}
		existing, ok := unique[k]
		if !ok || (item.Explicit && !existing.Explicit) {
			unique[k] = item
		}
	}

	list := make([]tidalV1AlbumItem, 0, len(unique))
	for _, item := range unique {
		list = append(list, item)
	}
	sort.SliceStable(list, func(i, j int) bool {
		return list[i].ReleaseDate > list[j].ReleaseDate
	})

	out := make([]library.Album, 0, len(list))
	for _, item := range list {
		out = append(out, item.toLibraryAlbum(artistName, artistID, "320"))
	}
	return out
}

type monochromeRelease struct {
	ID          string                `json:"id"`
	ReleaseID   string                `json:"releaseId"`
	Title       string                `json:"title"`
	ArtistNames []string              `json:"artistNames"`
	Artwork     string                `json:"artwork"`
	Cover       string                `json:"cover"`
	ReleaseDate string                `json:"releaseDate"`
	TrackCount  int                   `json:"trackCount"`
	ReleaseType string                `json:"releaseType"`
	Tracks      []monochromeTrackItem `json:"tracks"`
}

func (r monochromeRelease) toLibraryAlbum(fallbackArtist, fallbackArtistID string) library.Album {
	id := firstNonEmpty(r.ReleaseID, r.ID)
	artist := fallbackArtist
	if len(r.ArtistNames) > 0 && strings.TrimSpace(r.ArtistNames[0]) != "" {
		artist = strings.TrimSpace(r.ArtistNames[0])
	}
	relType := strings.ToUpper(strings.TrimSpace(r.ReleaseType))
	if relType == "" {
		relType = "ALBUM"
	}
	count := r.TrackCount
	if count == 0 {
		count = len(r.Tracks)
	}
	return library.Album{
		ID:          "mono:" + id,
		Title:       strings.TrimSpace(r.Title),
		Artist:      artist,
		ArtistID:    fallbackArtistID,
		ReleaseDate: strings.TrimSpace(r.ReleaseDate),
		TrackCount:  count,
		Type:        relType,
		Cover:       CoverURL(firstNonEmpty(r.Artwork, r.Cover), "320"),
	}
}

func (p *Provider) fetchMonochromeArtist(ctx context.Context, cleanID string) (*library.Artist, error) {
	if p.monochromeURL == "" {
		return nil, library.ErrNotFound
	}
	u := p.monochromeURL + "/artists/" + url.PathEscape(cleanID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := p.apiClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, library.ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("monochrome artist status %d", resp.StatusCode)
	}

	var payload struct {
		ID          string                `json:"id"`
		ArtistID    string                `json:"artistId"`
		Name        string                `json:"name"`
		DisplayName string                `json:"displayName"`
		Avatar      string                `json:"avatar"`
		Picture     string                `json:"picture"`
		TopTracks   []monochromeTrackItem `json:"topTracks"`
		Albums      []monochromeRelease   `json:"albums"`
		Singles     []monochromeRelease   `json:"singles"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}

	name := firstNonEmpty(payload.DisplayName, payload.Name, "Unknown Artist")
	artistID := "mono:" + firstNonEmpty(payload.ArtistID, payload.ID, cleanID)
	metas := make([]trackMeta, 0, len(payload.TopTracks))
	for _, t := range payload.TopTracks {
		m := t.toMeta()
		if m.ID != "" {
			m.ID = "mono:" + m.ID
			metas = append(metas, m)
		}
	}
	albums := make([]library.Album, 0, len(payload.Albums))
	for _, a := range payload.Albums {
		albums = append(albums, a.toLibraryAlbum(name, artistID))
	}
	singles := make([]library.Album, 0, len(payload.Singles))
	for _, s := range payload.Singles {
		singles = append(singles, s.toLibraryAlbum(name, artistID))
	}
	return &library.Artist{
		ID:            artistID,
		Name:          name,
		Picture:       CoverURL(firstNonEmpty(payload.Avatar, payload.Picture), "750"),
		PopularTracks: p.cacheAndConvertMetas(metas),
		Albums:        albums,
		Singles:       singles,
	}, nil
}

func (p *Provider) fetchMonochromeAlbum(ctx context.Context, cleanID string) (*library.AlbumDetail, error) {
	if p.monochromeURL == "" {
		return nil, library.ErrNotFound
	}
	u := p.monochromeURL + "/releases/" + url.PathEscape(cleanID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := p.apiClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, library.ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("monochrome release status %d", resp.StatusCode)
	}

	var rel monochromeRelease
	if err := json.NewDecoder(resp.Body).Decode(&rel); err != nil {
		return nil, err
	}

	alb := rel.toLibraryAlbum("", "")
	metas := make([]trackMeta, 0, len(rel.Tracks))
	for _, t := range rel.Tracks {
		m := t.toMeta()
		if m.ID == "" {
			continue
		}
		m.ID = "mono:" + m.ID
		if m.Album == "" {
			m.Album = alb.Title
		}
		if m.AlbumID == "" {
			m.AlbumID = alb.ID
		}
		if m.Cover == "" {
			m.Cover = alb.Cover
		}
		metas = append(metas, m)
	}
	return &library.AlbumDetail{
		Album:  alb,
		Tracks: p.cacheAndConvertMetas(metas),
	}, nil
}
