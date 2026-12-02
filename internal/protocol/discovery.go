package protocol

type DirectConversation struct {
	ID   string `json:"conv_id"`
	Peer string `json:"peer_uid"`
}

type ConversationPage struct {
	Conversations []DirectConversation `json:"conversations"`
	NextCursor    string               `json:"next_cursor,omitempty"`
}
