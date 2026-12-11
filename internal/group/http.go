package group

import (
	"context"
	"encoding/json"
	"errors"
	"im/api/imv1"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"im/internal/auth"
	"im/internal/store"
)

type Handlers struct {
	notify func(context.Context, imv1.EventType, string, string)
	svc    *Service
	secret []byte
}

func NewHandlers(svc *Service, secret []byte) *Handlers {
	return &Handlers{svc: svc, secret: secret}
}

func (h *Handlers) WithEvents(fn func(context.Context, imv1.EventType, string, string)) *Handlers {
	h.notify = fn
	return h
}

func (h *Handlers) changed(r *http.Request, kind imv1.EventType, gid, uid string) {
	if h.notify != nil {
		h.notify(r.Context(), kind, gid, uid)
	}
}

func (h *Handlers) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /groups", h.create)
	mux.HandleFunc("GET /groups", h.list)
	mux.HandleFunc("GET /groups/{id}", h.get)
	mux.HandleFunc("PATCH /groups/{id}", h.rename)
	mux.HandleFunc("GET /groups/{id}/members", h.members)
	mux.HandleFunc("POST /groups/{id}/members", h.invite)
	mux.HandleFunc("DELETE /groups/{id}/members/{uid}", h.kick)
	mux.HandleFunc("POST /groups/{id}/leave", h.leave)
	mux.HandleFunc("POST /groups/{id}/disband", h.disband)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// errMap 哨兵错误 → HTTP 状态与错误码，顺序即匹配优先级。
var errMap = []struct {
	err  error
	code int
	msg  string
}{
	{ErrInvalidName, http.StatusBadRequest, "invalid_name"},
	{store.ErrGroupNotFound, http.StatusNotFound, "group_not_found"},
	{store.ErrUserNotFound, http.StatusNotFound, "user_not_found"},
	{store.ErrNotGroupMember, http.StatusNotFound, "not_group_member"},
	{store.ErrNotGroupOwner, http.StatusForbidden, "not_group_owner"},
	{store.ErrOwnerCannotLeave, http.StatusForbidden, "owner_cannot_leave"},
	{store.ErrGroupDissolved, http.StatusConflict, "group_dissolved"},
	{store.ErrGroupFull, http.StatusConflict, "group_full"},
}

func writeGroupErr(w http.ResponseWriter, err error) {
	for _, m := range errMap {
		if errors.Is(err, m.err) {
			writeErr(w, m.code, m.msg)
			return
		}
	}
	slog.Error("group internal error", "err", err)
	writeErr(w, http.StatusInternalServerError, "internal")
}

// uidFromRequest 解析 Bearer token，失败写 401。
func (h *Handlers) uidFromRequest(w http.ResponseWriter, r *http.Request) (string, bool) {
	const prefix = "Bearer "
	hdr := r.Header.Get("Authorization")
	if !strings.HasPrefix(hdr, prefix) {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return "", false
	}
	uid, err := auth.ParseAccessToken(strings.TrimPrefix(hdr, prefix), h.secret)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return "", false
	}
	return uid, true
}

// decodeBody 限 64KB，解析失败写 400。
func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	body, err := io.ReadAll(r.Body)
	if err != nil || json.Unmarshal(body, v) != nil {
		writeErr(w, http.StatusBadRequest, "invalid_body")
		return false
	}
	return true
}

// groupJSON 对外群视图，snake_case 字段；时间为 RFC3339，active 群 dissolved_at 为 null。
type groupJSON struct {
	ID          string     `json:"id"`
	Name        string     `json:"name"`
	OwnerUID    string     `json:"owner_uid"`
	Status      int8       `json:"status"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	DissolvedAt *time.Time `json:"dissolved_at"`
}

func toGroupJSON(g store.Group) groupJSON {
	return groupJSON{
		ID:          g.ID,
		Name:        g.Name,
		OwnerUID:    g.OwnerUID,
		Status:      g.Status,
		CreatedAt:   g.CreatedAt,
		UpdatedAt:   g.UpdatedAt,
		DissolvedAt: g.DissolvedAt,
	}
}

func (h *Handlers) create(w http.ResponseWriter, r *http.Request) {
	uid, ok := h.uidFromRequest(w, r)
	if !ok {
		return
	}
	var body struct {
		Name    string   `json:"name"`
		Members []string `json:"members"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	g, err := h.svc.Create(r.Context(), uid, body.Name, body.Members)
	if err != nil {
		writeGroupErr(w, err)
		return
	}
	h.changed(r, imv1.EventType_GROUP_CREATED, g.ID, uid)
	writeJSON(w, http.StatusCreated, toGroupJSON(*g))
}

func (h *Handlers) list(w http.ResponseWriter, r *http.Request) {
	uid, ok := h.uidFromRequest(w, r)
	if !ok {
		return
	}
	gs, err := h.svc.List(r.Context(), uid)
	if err != nil {
		writeGroupErr(w, err)
		return
	}
	out := make([]groupJSON, 0, len(gs))
	for _, g := range gs {
		out = append(out, toGroupJSON(g))
	}
	writeJSON(w, http.StatusOK, map[string]any{"groups": out})
}

func (h *Handlers) get(w http.ResponseWriter, r *http.Request) {
	uid, ok := h.uidFromRequest(w, r)
	if !ok {
		return
	}
	g, err := h.svc.Get(r.Context(), r.PathValue("id"), uid)
	if err != nil {
		writeGroupErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toGroupJSON(*g))
}

func (h *Handlers) rename(w http.ResponseWriter, r *http.Request) {
	uid, ok := h.uidFromRequest(w, r)
	if !ok {
		return
	}
	var body struct {
		Name string `json:"name"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	if err := h.svc.Rename(r.Context(), r.PathValue("id"), uid, body.Name); err != nil {
		writeGroupErr(w, err)
		return
	}
	h.changed(r, imv1.EventType_GROUP_RENAMED, r.PathValue("id"), uid)
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handlers) members(w http.ResponseWriter, r *http.Request) {
	uid, ok := h.uidFromRequest(w, r)
	if !ok {
		return
	}
	uids, err := h.svc.Members(r.Context(), r.PathValue("id"), uid)
	if err != nil {
		writeGroupErr(w, err)
		return
	}
	if uids == nil {
		uids = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"members": uids})
}

func (h *Handlers) invite(w http.ResponseWriter, r *http.Request) {
	uid, ok := h.uidFromRequest(w, r)
	if !ok {
		return
	}
	var body struct {
		UIDs []string `json:"uids"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	added, err := h.svc.Invite(r.Context(), r.PathValue("id"), uid, body.UIDs)
	if err != nil {
		writeGroupErr(w, err)
		return
	}
	if added > 0 {
		h.changed(r, imv1.EventType_GROUP_MEMBER_JOINED, r.PathValue("id"), uid)
	}
	writeJSON(w, http.StatusOK, map[string]any{"added": added})
}

func (h *Handlers) kick(w http.ResponseWriter, r *http.Request) {
	uid, ok := h.uidFromRequest(w, r)
	if !ok {
		return
	}
	if err := h.svc.Kick(r.Context(), r.PathValue("id"), uid, r.PathValue("uid")); err != nil {
		writeGroupErr(w, err)
		return
	}
	h.changed(r, imv1.EventType_GROUP_MEMBER_KICKED, r.PathValue("id"), r.PathValue("uid"))
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handlers) leave(w http.ResponseWriter, r *http.Request) {
	uid, ok := h.uidFromRequest(w, r)
	if !ok {
		return
	}
	if err := h.svc.Leave(r.Context(), r.PathValue("id"), uid); err != nil {
		writeGroupErr(w, err)
		return
	}
	h.changed(r, imv1.EventType_GROUP_MEMBER_LEFT, r.PathValue("id"), uid)
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handlers) disband(w http.ResponseWriter, r *http.Request) {
	uid, ok := h.uidFromRequest(w, r)
	if !ok {
		return
	}
	if err := h.svc.Disband(r.Context(), r.PathValue("id"), uid); err != nil {
		writeGroupErr(w, err)
		return
	}
	h.changed(r, imv1.EventType_GROUP_DISBANDED, r.PathValue("id"), uid)
	w.WriteHeader(http.StatusNoContent)
}
