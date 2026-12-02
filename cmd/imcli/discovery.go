package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"im/internal/protocol"
)

func listDirectConversations(httpAddr, token string, out io.Writer) error {
	endpoint := strings.TrimRight(httpAddr, "/") + "/conversations"
	client := &http.Client{Timeout: 5 * time.Second}
	var cursor string
	total := 0
	for {
		req, err := http.NewRequest(http.MethodGet, endpoint+"?after="+url.QueryEscape(cursor), nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return fmt.Errorf("list conversations: %s", resp.Status)
		}
		var page protocol.ConversationPage
		err = json.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		if err != nil {
			return err
		}
		for _, conv := range page.Conversations {
			fmt.Fprintf(out, "peer=%q conv_id=%q\n", conv.Peer, conv.ID)
		}
		total += len(page.Conversations)
		if page.NextCursor == "" {
			if total == 0 {
				fmt.Fprintln(out, "暂无单聊会话")
			}
			return nil
		}
		if page.NextCursor <= cursor {
			return fmt.Errorf("conversation cursor did not advance")
		}
		cursor = page.NextCursor
	}
}
