package protocol

import (
	"encoding/hex"
	"strings"
	"unicode/utf8"
)

// DirectConversationID preserves existing direct message keys and encodes ambiguous usernames.
func DirectConversationID(a, b string) string {
	if a > b {
		a, b = b, a
	}
	if strings.Contains(a, ":") || strings.Contains(b, ":") {
		return "p2:" + hex.EncodeToString([]byte(a)) + ":" + hex.EncodeToString([]byte(b))
	}
	return "p:" + a + ":" + b
}

func DirectParticipants(id string) (a, b string, ok bool) {
	kind, rest, _ := strings.Cut(id, ":")
	a, b, ok = strings.Cut(rest, ":")
	if !ok || a == "" || b == "" || strings.Contains(b, ":") {
		return "", "", false
	}
	switch kind {
	case "p":
	case "p2":
		left, leftErr := hex.DecodeString(a)
		right, rightErr := hex.DecodeString(b)
		if leftErr != nil || rightErr != nil {
			return "", "", false
		}
		a, b = string(left), string(right)
	default:
		return "", "", false
	}
	return a, b, utf8.ValidString(a) && utf8.ValidString(b) && id == DirectConversationID(a, b)
}

func GroupConversationID(id string) string {
	return "g:" + strings.ToLower(id)
}
