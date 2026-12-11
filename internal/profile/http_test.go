package profile

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"im/internal/auth"
	"im/internal/store"
)

type memoryProfiles struct {
	users   map[string]store.Profile
	avatars map[string][]byte
}

func (s *memoryProfiles) GetProfile(_ context.Context, uid string) (*store.Profile, error) {
	p, ok := s.users[uid]
	if !ok {
		return nil, nil
	}
	return &p, nil
}

func (s *memoryProfiles) SetNickname(_ context.Context, uid, nickname string) (*store.Profile, error) {
	p, ok := s.users[uid]
	if !ok {
		return nil, nil
	}
	p.Nickname = nickname
	s.users[uid] = p
	return &p, nil
}

func (s *memoryProfiles) SetAvatar(_ context.Context, uid, key string, png []byte) (*store.Profile, error) {
	p, ok := s.users[uid]
	if !ok {
		return nil, nil
	}
	delete(s.avatars, p.AvatarKey)
	p.AvatarKey = key
	if key != "" {
		s.avatars[key] = png
	}
	s.users[uid] = p
	return &p, nil
}

func (s *memoryProfiles) GetAvatar(_ context.Context, key string) ([]byte, error) {
	return s.avatars[key], nil
}

func (s *memoryProfiles) Profiles(_ context.Context, uids []string) ([]store.Profile, error) {
	var profiles []store.Profile
	for _, uid := range uids {
		if p, ok := s.users[uid]; ok {
			profiles = append(profiles, p)
		}
	}
	return profiles, nil
}

func (s *memoryProfiles) SearchProfiles(_ context.Context, query, after string, limit int) ([]store.Profile, error) {
	var profiles []store.Profile
	trimmed := strings.TrimSpace(query)
	for uid, p := range s.users {
		if uid > after && (strings.HasPrefix(p.UID, query) || strings.HasPrefix(p.UID, trimmed) || strings.HasPrefix(p.Nickname, trimmed)) {
			profiles = append(profiles, p)
		}
	}
	slices.SortFunc(profiles, func(a, b store.Profile) int { return strings.Compare(a.UID, b.UID) })
	return profiles[:min(limit, len(profiles))], nil
}

func newProfileTest(t *testing.T, profiles ...store.Profile) (*http.ServeMux, string) {
	t.Helper()
	secret := []byte("profile-http-test-secret")
	token, err := auth.IssueAccessToken("alice", secret, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	st := &memoryProfiles{users: make(map[string]store.Profile), avatars: make(map[string][]byte)}
	for _, p := range profiles {
		st.users[p.UID] = p
	}
	mux := http.NewServeMux()
	Register(mux, st, secret)
	return mux, token
}

func request(mux *http.ServeMux, token, method, path string, body io.Reader) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, body)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	return w
}

func requireResponse(t *testing.T, w *httptest.ResponseRecorder, status int, body string) {
	t.Helper()
	if w.Code != status || body != "" && strings.TrimSpace(w.Body.String()) != body {
		t.Fatalf("response was %d %s, want %d %s", w.Code, w.Body.String(), status, body)
	}
}

func TestProfileRoutesRequireBearerToken(t *testing.T) {
	mux, _ := newProfileTest(t, store.Profile{UID: "alice"})
	for _, route := range []struct{ method, path string }{
		{"GET", "/me"}, {"PATCH", "/me"}, {"PUT", "/me/avatar"}, {"DELETE", "/me/avatar"},
		{"GET", "/users/search?q=alice"}, {"POST", "/users/profiles"},
	} {
		t.Run(route.method+route.path, func(t *testing.T) {
			for _, token := range []string{"", "invalid-token"} {
				requireResponse(t, request(mux, token, route.method, route.path, nil), http.StatusUnauthorized, "")
			}
		})
	}
}

func TestMeNicknameChangesAndResets(t *testing.T) {
	mux, token := newProfileTest(t, store.Profile{UID: "alice"}, store.Profile{UID: "bob", Nickname: "Bobby"})
	const blank = `{"uid":"alice","nickname":"","avatar_url":""}`
	requireResponse(t, request(mux, token, "GET", "/me", nil), http.StatusOK, blank)

	nickname := strings.Repeat("好", 32)
	w := request(mux, token, "PATCH", "/me", strings.NewReader(`{"nickname":"　`+nickname+` "}`))
	want := `{"uid":"alice","nickname":"` + nickname + `","avatar_url":""}`
	requireResponse(t, w, http.StatusOK, want)
	requireResponse(t, request(mux, token, "GET", "/me", nil), http.StatusOK, want)
	requireResponse(t, request(mux, token, "PATCH", "/me", strings.NewReader(`{"nickname":""}`)), http.StatusOK, blank)
}

func TestMeRejectsInvalidNicknames(t *testing.T) {
	mux, token := newProfileTest(t, store.Profile{UID: "alice", Nickname: "Alice"})
	for _, body := range []string{
		`{"nickname":"` + strings.Repeat("好", 33) + `"}`,
		`{"nickname":"a\u0000b"}`,
		`{"nickname":"Alice\n"}`,
		`{"nickname":null}`,
		`{}`,
		`{"nickname":"Alice"}{}`,
	} {
		requireResponse(t, request(mux, token, "PATCH", "/me", strings.NewReader(body)), http.StatusBadRequest, "")
	}
	requireResponse(t, request(mux, token, "GET", "/me", nil), http.StatusOK, `{"uid":"alice","nickname":"Alice","avatar_url":""}`)
}

func TestMissingSelfProfile(t *testing.T) {
	mux, token := newProfileTest(t)
	requireResponse(t, request(mux, token, "GET", "/me", nil), http.StatusNotFound, "")
	requireResponse(t, request(mux, token, "PATCH", "/me", strings.NewReader(`{"nickname":"Alice"}`)), http.StatusNotFound, "")
	requireResponse(t, request(mux, token, "DELETE", "/me/avatar", nil), http.StatusNotFound, "")
}

func TestSearchTrimsQueryAndPaginates(t *testing.T) {
	profiles := []store.Profile{{UID: "alice", Nickname: "Other"}}
	for i := 1; i <= 21; i++ {
		profiles = append(profiles, store.Profile{UID: fmt.Sprintf("user-%02d", i), Nickname: "Searchable"})
	}
	mux, token := newProfileTest(t, profiles...)
	w := request(mux, token, "GET", "/users/search?q=%20Search%20", nil)
	requireResponse(t, w, http.StatusOK, "")
	var page struct {
		Users []struct {
			UID string `json:"uid"`
		} `json:"users"`
		Next string `json:"next_cursor"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Users) != 20 || page.Users[0].UID != "user-01" || page.Users[19].UID != "user-20" || page.Next != "user-20" {
		t.Fatalf("unexpected first page: %+v", page)
	}
	requireResponse(t, request(mux, token, "GET", "/users/search?q=Search&after="+page.Next, nil), http.StatusOK,
		`{"users":[{"uid":"user-21","nickname":"Searchable","avatar_url":""}]}`)
	requireResponse(t, request(mux, token, "GET", "/users/search?q=missing", nil), http.StatusOK, `{"users":[]}`)
	requireResponse(t, request(mux, token, "GET", "/users/search?q=%20%20", nil), http.StatusOK, `{"users":[]}`)
}

func TestSearchRejectsOutOfBoundsInputs(t *testing.T) {
	mux, token := newProfileTest(t)
	for _, query := range []string{"q=" + strings.Repeat("a", 33), "q=%FF", "q=%ZZ", "after=" + strings.Repeat("a", 33)} {
		requireResponse(t, request(mux, token, "GET", "/users/search?"+query, nil), http.StatusBadRequest, "")
	}
}

func TestBatchProfilesReturnsPublicFields(t *testing.T) {
	const key = "0123456789abcdef0123456789abcdef"
	mux, token := newProfileTest(t, store.Profile{UID: "bob", Nickname: "Bobby", AvatarKey: key})
	requireResponse(t, request(mux, token, "POST", "/users/profiles", strings.NewReader(`{"uids":["bob","missing"]}`)), http.StatusOK,
		`{"users":[{"uid":"bob","nickname":"Bobby","avatar_url":"/avatars/0123456789abcdef0123456789abcdef"}]}`)
	requireResponse(t, request(mux, token, "POST", "/users/profiles", strings.NewReader(`{"uids":[]}`)), http.StatusOK, `{"users":[]}`)
	body := `{"uids":[` + strings.Repeat(`"unknown",`, 99) + `"bob"]}`
	requireResponse(t, request(mux, token, "POST", "/users/profiles", strings.NewReader(body)), http.StatusOK,
		`{"users":[{"uid":"bob","nickname":"Bobby","avatar_url":"/avatars/0123456789abcdef0123456789abcdef"}]}`)
	body = `{"uids":[` + strings.Repeat(`"unknown",`, 100) + `"bob"]}`
	requireResponse(t, request(mux, token, "POST", "/users/profiles", strings.NewReader(body)), http.StatusBadRequest, "")
}

func encodeJPEG(t *testing.T, width, height int) []byte {
	t.Helper()
	var raw bytes.Buffer
	if err := jpeg.Encode(&raw, image.NewRGBA(image.Rect(0, 0, width, height)), nil); err != nil {
		t.Fatal(err)
	}
	return raw.Bytes()
}

func TestAvatarJPEGRoundTripAndRemoval(t *testing.T) {
	mux, token := newProfileTest(t, store.Profile{UID: "alice", Nickname: "Alice"})
	raw := append(encodeJPEG(t, 1024, 256), []byte("discard this trailing content")...)
	w := request(mux, token, "PUT", "/me/avatar", bytes.NewReader(raw))
	requireResponse(t, w, http.StatusOK, "")
	var me struct {
		URL string `json:"avatar_url"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^/avatars/[0-9a-f]{32}$`).MatchString(me.URL) {
		t.Fatalf("invalid avatar URL: %q", me.URL)
	}
	requireResponse(t, request(mux, token, "GET", "/me", nil), http.StatusOK,
		`{"uid":"alice","nickname":"Alice","avatar_url":"`+me.URL+`"}`)
	served := request(mux, "", "GET", me.URL, nil)
	requireResponse(t, served, http.StatusOK, "")
	if served.Header().Get("Content-Type") != "image/png" ||
		served.Header().Get("X-Content-Type-Options") != "nosniff" ||
		!strings.Contains(served.Header().Get("Cache-Control"), "public") ||
		!strings.Contains(served.Header().Get("Cache-Control"), "max-age=") {
		t.Fatalf("unexpected avatar headers: %v", served.Header())
	}
	decoded, err := png.Decode(bytes.NewReader(served.Body.Bytes()))
	if err != nil || decoded.Bounds().Size() != image.Pt(512, 128) {
		t.Fatalf("avatar should be a 512x128 PNG, got %v, %v", decoded, err)
	}
	if bytes.Contains(served.Body.Bytes(), []byte("discard this trailing content")) {
		t.Fatal("avatar contains bytes from after the input image")
	}
	requireResponse(t, request(mux, token, "DELETE", "/me/avatar", nil), http.StatusOK,
		`{"uid":"alice","nickname":"Alice","avatar_url":""}`)
	requireResponse(t, request(mux, "", "GET", me.URL, nil), http.StatusNotFound, "")
}

func TestAvatarPNGRetainsAlpha(t *testing.T) {
	mux, token := newProfileTest(t, store.Profile{UID: "alice"})
	var raw bytes.Buffer
	img := image.NewNRGBA(image.Rect(0, 0, 2, 2))
	img.SetNRGBA(0, 0, color.NRGBA{R: 255, A: 128})
	if err := png.Encode(&raw, img); err != nil {
		t.Fatal(err)
	}
	w := request(mux, token, "PUT", "/me/avatar", &raw)
	requireResponse(t, w, http.StatusOK, "")
	var me struct {
		URL string `json:"avatar_url"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &me); err != nil {
		t.Fatal(err)
	}
	served := request(mux, "", "GET", me.URL, nil)
	requireResponse(t, served, http.StatusOK, "")
	decoded, err := png.Decode(bytes.NewReader(served.Body.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, alpha := decoded.At(0, 0).RGBA()
	if decoded.Bounds().Size() != image.Pt(2, 2) || alpha != 0x8080 {
		t.Fatalf("avatar should retain dimensions and alpha, got %v and %x", decoded.Bounds(), alpha)
	}
}

func TestAvatarRejectsInvalidUpload(t *testing.T) {
	mux, token := newProfileTest(t, store.Profile{UID: "alice"})
	valid := encodeJPEG(t, 32, 32)
	for _, tc := range []struct {
		name   string
		body   []byte
		status int
	}{
		{"oversize", make([]byte, (2<<20)+1), http.StatusRequestEntityTooLarge},
		{"svg", []byte(`<svg xmlns="http://www.w3.org/2000/svg"/>`), http.StatusBadRequest},
		{"truncated", valid[:len(valid)-12], http.StatusBadRequest},
		{"excessive dimensions", encodeJPEG(t, 5000, 1), http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireResponse(t, request(mux, token, "PUT", "/me/avatar", bytes.NewReader(tc.body)), tc.status, "")
		})
	}
	requireResponse(t, request(mux, token, "GET", "/me", nil), http.StatusOK, `{"uid":"alice","nickname":"","avatar_url":""}`)
}
