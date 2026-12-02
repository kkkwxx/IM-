package main

import "testing"

func TestTargetConversationSingle(t *testing.T) {
	convID, to, err := targetConversation("alice", "bob", "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if convID != "p:alice:bob" {
		t.Fatalf("convID = %q, want p:alice:bob", convID)
	}
	if to != "bob" {
		t.Fatalf("to = %q, want bob", to)
	}
}

func TestTargetConversationGroup(t *testing.T) {
	convID, to, err := targetConversation("alice", "", "abc123")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if convID != "g:abc123" {
		t.Fatalf("convID = %q, want g:abc123", convID)
	}
	if to != "g:abc123" {
		t.Fatalf("to = %q, want g:abc123", to)
	}
}

func TestTargetConversationRejectsBoth(t *testing.T) {
	if _, _, err := targetConversation("alice", "bob", "abc123"); err == nil {
		t.Fatal("peer and group both set should return error")
	}
}

func TestTargetConversationRejectsNeither(t *testing.T) {
	if _, _, err := targetConversation("alice", "", ""); err == nil {
		t.Fatal("peer and group both empty should return error")
	}
}
