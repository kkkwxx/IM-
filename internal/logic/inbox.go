package logic

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"unicode/utf8"

	"im/api/imv1"
	"im/internal/auth"
	"im/internal/store"
)

// Inbox is separate from the CLI's direct-only discovery contract.
func Inbox(st *store.Store, secret []byte, events *Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		uid, err := auth.ParseAccessToken(token, secret)
		if !ok || err != nil {
			http.Error(w, "unauthorized", 401)
			return
		}
		valid := func(id string) bool { return utf8.ValidString(id) && utf8.RuneCountInString(id) <= 516 }
		switch r.Method {
		case http.MethodGet:
			after := r.URL.Query().Get("after")
			if !valid(after) {
				http.Error(w, "invalid cursor", 400)
				return
			}
			const size = 100
			visible := make([]store.Summary, 0, size+1)
			next := ""
			for {
				rows, err := st.Inbox(r.Context(), uid, after, size+1)
				if err != nil {
					slog.Error("inbox lookup", "err", err)
					http.Error(w, "lookup failed", 500)
					return
				}
				for _, row := range rows {
					if row.Group != nil || row.Peer != "" {
						visible = append(visible, row)
					}
				}
				if len(visible) > size {
					visible = visible[:size]
					next = visible[size-1].ID
					break
				}
				if len(rows) <= size {
					break
				}
				after = rows[len(rows)-1].ID
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]any{"conversations": visible, "next_cursor": next})
		case http.MethodPatch:
			var patch store.InboxPatch
			dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
			dec.DisallowUnknownFields()
			if dec.Decode(&patch) != nil || dec.Decode(new(any)) != io.EOF || !valid(patch.ID) || patch.ID == "" || patch.Read < 0 || (patch.Read == 0 && patch.Pinned == nil && patch.Muted == nil) {
				http.Error(w, "invalid settings", 400)
				return
			}
			err := st.PatchInbox(r.Context(), uid, patch.ID, patch)
			if errors.Is(err, store.ErrInboxAccess) {
				http.Error(w, "conversation unavailable", 404)
				return
			}
			if err != nil {
				slog.Error("inbox update", "err", err)
				http.Error(w, "update failed", 500)
				return
			}
			kind := imv1.EventType_READ_POSITION_UPDATED
			if patch.Pinned != nil || patch.Muted != nil {
				kind = imv1.EventType_CONVERSATION_SETTINGS_UPDATED
			}
			events.InboxChanged(r.Context(), uid, patch.ID, kind)
			w.WriteHeader(204)
		default:
			w.Header().Set("Allow", "GET, PATCH")
			http.Error(w, "method not allowed", 405)
		}
	}
}
