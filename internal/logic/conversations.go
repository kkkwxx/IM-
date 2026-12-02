package logic

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"im/internal/auth"
	"im/internal/protocol"
)

type conversationIndex interface {
	ListDirectIDs(context.Context, string, string, int) ([]string, error)
}

func DirectConversations(index conversationIndex, secret []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		uid, err := auth.ParseAccessToken(token, secret)
		if !ok || err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		q := r.URL.Query()
		after := q.Get("after")
		limit := 50
		if raw := q.Get("limit"); raw != "" {
			limit, err = strconv.Atoi(raw)
		}
		if err != nil || limit < 1 || limit > 100 || !utf8.ValidString(after) || utf8.RuneCountInString(after) > 516 {
			http.Error(w, "invalid pagination", http.StatusBadRequest)
			return
		}
		page, err := directPage(r.Context(), index, uid, after, limit)
		if err != nil {
			slog.Error("list direct conversations", "err", err)
			http.Error(w, "conversation lookup failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(page)
	}
}

func directPage(ctx context.Context, index conversationIndex, uid, after string, limit int) (protocol.ConversationPage, error) {
	page := protocol.ConversationPage{Conversations: []protocol.DirectConversation{}}
	// Older deployments may contain ambiguous conversation keys. Never expose one as a cursor.
	for {
		ids, err := index.ListDirectIDs(ctx, uid, after, limit+1)
		if err != nil {
			return page, err
		}
		for _, id := range ids {
			a, b, canonical := protocol.DirectParticipants(id)
			if !canonical || (uid != a && uid != b) {
				continue
			}
			if len(page.Conversations) == limit {
				page.NextCursor = page.Conversations[limit-1].ID
				return page, nil
			}
			peer := a
			if uid == a {
				peer = b
			}
			page.Conversations = append(page.Conversations, protocol.DirectConversation{ID: id, Peer: peer})
		}
		if len(ids) <= limit {
			return page, nil
		}
		after = ids[len(ids)-1]
	}
}
