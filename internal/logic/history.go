package logic

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"im/internal/auth"
	"im/internal/protocol"
	"im/internal/store"
)

type historyStore interface {
	IsGroupMember(context.Context, string, string) (bool, error)
	HistoryPage(context.Context, string, int64, int) ([]store.Message, error)
}

type historyMessage struct {
	Seq       int64  `json:"seq,string"`
	MsgID     string `json:"msgId"`
	From      string `json:"from"`
	To        string `json:"to"`
	Direct    bool   `json:"direct"`
	Content   string `json:"content"`
	Timestamp int64  `json:"timestampMs"`
}

func History(st historyStore, secret []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		uid, err := auth.ParseAccessToken(token, secret)
		if !ok || err != nil {
			http.Error(w, "unauthorized", 401)
			return
		}
		q := r.URL.Query()
		id := q.Get("conv_id")
		var before int64
		if q.Has("before_seq") {
			before, err = strconv.ParseInt(q.Get("before_seq"), 10, 64)
			if err != nil || before <= 0 {
				http.Error(w, "invalid cursor", 400)
				return
			}
		}
		limit := 50
		if q.Has("limit") {
			limit, err = strconv.Atoi(q.Get("limit"))
		}
		if err != nil || limit < 1 || limit > 100 || len(id) > 2064 {
			http.Error(w, "invalid page", 400)
			return
		}
		a, b, direct := protocol.DirectParticipants(id)
		allowed := direct && (uid == a || uid == b)
		if gid, group := strings.CutPrefix(id, "g:"); group && len(gid) == 16 && protocol.GroupConversationID(gid) == id {
			allowed, err = st.IsGroupMember(r.Context(), gid, uid)
			if err != nil {
				http.Error(w, "membership unavailable", 500)
				return
			}
		}
		if !allowed {
			http.Error(w, "conversation unavailable", 403)
			return
		}
		rows, err := st.HistoryPage(r.Context(), id, before, limit+1)
		if err != nil {
			http.Error(w, "history unavailable", 500)
			return
		}
		more := len(rows) > limit
		if more {
			rows = rows[:limit]
		}
		out := make([]historyMessage, len(rows))
		for i := range rows {
			m := committedEnvelope(&rows[i])
			out[len(rows)-1-i] = historyMessage{Seq: rows[i].Seq, MsgID: m.MsgId, From: m.From, To: m.To, Direct: m.Direct, Content: m.Content, Timestamp: m.TimestampMs}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"messages": out, "hasMore": more})
	}
}
