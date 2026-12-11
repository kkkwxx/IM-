package profile

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"

	"im/internal/auth"
	"im/internal/store"
)

const (
	maxNameRunes   = 32
	maxProfileUIDs = 100
	searchPageSize = 20
)

type profileStore interface {
	GetProfile(context.Context, string) (*store.Profile, error)
	Profiles(context.Context, []string) ([]store.Profile, error)
	SearchProfiles(context.Context, string, string, int) ([]store.Profile, error)
	SetNickname(context.Context, string, string) (*store.Profile, error)
	SetAvatar(context.Context, string, string, []byte) (*store.Profile, error)
	GetAvatar(context.Context, string) ([]byte, error)
}

type handlers struct {
	store profileStore
}

// Register adds the profile and avatar routes to mux.
func Register(mux *http.ServeMux, st profileStore, secret []byte) {
	h := &handlers{store: st}
	mux.HandleFunc("GET /me", requireAuth(secret, h.me))
	mux.HandleFunc("PATCH /me", requireAuth(secret, h.setNickname))
	mux.HandleFunc("PUT /me/avatar", requireAuth(secret, h.putAvatar))
	mux.HandleFunc("DELETE /me/avatar", requireAuth(secret, h.deleteAvatar))
	mux.HandleFunc("GET /users/search", requireAuth(secret, h.search))
	mux.HandleFunc("POST /users/profiles", requireAuth(secret, h.profiles))
	mux.HandleFunc("GET /avatars/{key}", h.getAvatar)
}

func requireAuth(secret []byte, next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		uid, err := auth.ParseAccessToken(token, secret)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next(w, r, uid)
	}
}

type profileJSON struct {
	UID       string `json:"uid"`
	Nickname  string `json:"nickname"`
	AvatarURL string `json:"avatar_url"`
}

type profilesJSON struct {
	Users      []profileJSON `json:"users"`
	NextCursor string        `json:"next_cursor,omitempty"`
}

func publicProfile(p store.Profile) profileJSON {
	out := profileJSON{UID: p.UID, Nickname: p.Nickname}
	if validAvatarKey(p.AvatarKey) {
		out.AvatarURL = "/avatars/" + p.AvatarKey
	}
	return out
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeInternalError(w http.ResponseWriter, err error) {
	slog.Error("profile internal error", "err", err)
	writeError(w, http.StatusInternalServerError, "internal")
}

func writeProfile(w http.ResponseWriter, p *store.Profile, err error) {
	if err != nil {
		writeInternalError(w, err)
		return
	}
	if p == nil {
		writeError(w, http.StatusNotFound, "user_not_found")
		return
	}
	writeJSON(w, http.StatusOK, publicProfile(*p))
}

func writeProfiles(w http.ResponseWriter, profiles []store.Profile, next string) {
	users := make([]profileJSON, 0, len(profiles))
	for _, p := range profiles {
		users = append(users, publicProfile(p))
	}
	writeJSON(w, http.StatusOK, profilesJSON{Users: users, NextCursor: next})
}

func decodeBody(w http.ResponseWriter, r *http.Request, target any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	raw, err := io.ReadAll(r.Body)
	if err != nil || !utf8.Valid(raw) || json.Unmarshal(raw, target) != nil {
		writeError(w, http.StatusBadRequest, "invalid_body")
		return false
	}
	return true
}

func (h *handlers) me(w http.ResponseWriter, r *http.Request, uid string) {
	p, err := h.store.GetProfile(r.Context(), uid)
	writeProfile(w, p, err)
}

func (h *handlers) setNickname(w http.ResponseWriter, r *http.Request, uid string) {
	var body struct {
		Nickname *string `json:"nickname"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	if body.Nickname == nil || strings.ContainsFunc(*body.Nickname, unicode.IsControl) {
		writeError(w, http.StatusBadRequest, "invalid_nickname")
		return
	}
	nickname := strings.TrimSpace(*body.Nickname)
	if utf8.RuneCountInString(nickname) > maxNameRunes {
		writeError(w, http.StatusBadRequest, "invalid_nickname")
		return
	}
	p, err := h.store.SetNickname(r.Context(), uid, nickname)
	writeProfile(w, p, err)
}

func (h *handlers) search(w http.ResponseWriter, r *http.Request, _ string) {
	params, err := url.ParseQuery(r.URL.RawQuery)
	query := params.Get("q")
	trimmed := strings.TrimSpace(query)
	after := params.Get("after")
	if err != nil || len(query) > maxNameRunes*utf8.UTFMax || !validNameLength(trimmed) || !validNameLength(after) {
		writeError(w, http.StatusBadRequest, "invalid_query")
		return
	}
	if trimmed == "" {
		writeProfiles(w, nil, "")
		return
	}
	profiles, err := h.store.SearchProfiles(r.Context(), query, after, searchPageSize+1)
	if err != nil {
		writeInternalError(w, err)
		return
	}
	var next string
	if len(profiles) > searchPageSize {
		profiles = profiles[:searchPageSize]
		next = profiles[len(profiles)-1].UID
	}
	writeProfiles(w, profiles, next)
}

func (h *handlers) profiles(w http.ResponseWriter, r *http.Request, _ string) {
	var body struct {
		UIDs []string `json:"uids"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	if body.UIDs == nil || len(body.UIDs) > maxProfileUIDs {
		writeError(w, http.StatusBadRequest, "invalid_uids")
		return
	}
	for _, uid := range body.UIDs {
		if uid == "" || !validNameLength(uid) {
			writeError(w, http.StatusBadRequest, "invalid_uids")
			return
		}
	}
	profiles, err := h.store.Profiles(r.Context(), body.UIDs)
	if err != nil {
		writeInternalError(w, err)
		return
	}
	writeProfiles(w, profiles, "")
}

func validNameLength(s string) bool {
	return utf8.ValidString(s) && utf8.RuneCountInString(s) <= maxNameRunes
}
