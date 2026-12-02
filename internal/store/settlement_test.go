package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSettlementWaitsForLateMessage(t *testing.T) {
	s, conv := testStore(t)
	ctx := context.Background()
	if err := s.InsertMessage(ctx, msg(conv, 2, "m2")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SettleSequences(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	if page, err := s.ListSettledMessages(ctx, conv, 0, 10); err != nil || len(page) != 0 {
		t.Fatalf("unsettled page: %+v, %v", page, err)
	}

	if err := s.InsertMessage(ctx, msg(conv, 1, "m1")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SettleSequences(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	if page, err := s.ListSettledMessages(ctx, conv, 0, 10); err != nil || len(page) != 2 || page[0].Seq != 1 || page[1].Seq != 2 {
		t.Fatalf("settled page: %+v, %v", page, err)
	}
}

func TestSettlementRejectsLateWriteAfterAbortingGap(t *testing.T) {
	s, conv := testStore(t)
	ctx := context.Background()
	if err := s.InsertMessage(ctx, msg(conv, 2, "m2")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.settleSequenceBatch(ctx, conv, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.InsertMessage(ctx, msg(conv, 1, "m1")); !errors.Is(err, ErrSeqAborted) {
		t.Fatalf("late seq 1: %v, want ErrSeqAborted", err)
	}
	if page, err := s.ListSettledMessages(ctx, conv, 0, 10); err != nil || len(page) != 1 || page[0].Seq != 2 {
		t.Fatalf("settled page: %+v, %v", page, err)
	}
	if err := s.InsertMessage(ctx, msg(conv, 3, "m1")); err != nil {
		t.Fatalf("original msg_id with a new seq: %v", err)
	}
}

func TestSettlementAndMessageWriteCompeteOnSameKey(t *testing.T) {
	s, conv := testStore(t)
	ctx := context.Background()
	if err := s.InsertMessage(ctx, msg(conv, 2, "m2")); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	written := make(chan error, 1)
	settled := make(chan error, 1)
	go func() {
		<-start
		written <- s.InsertMessage(ctx, msg(conv, 1, "m1"))
	}()
	go func() {
		<-start
		_, err := s.settleSequenceBatch(ctx, conv, 0)
		settled <- err
	}()
	close(start)
	writeErr, settleErr := <-written, <-settled
	if settleErr != nil || writeErr != nil && !errors.Is(writeErr, ErrSeqAborted) {
		t.Fatalf("race result: write=%v settle=%v", writeErr, settleErr)
	}
	page, err := s.ListSettledMessages(ctx, conv, 0, 10)
	if err != nil || len(page) == 0 || page[len(page)-1].Seq != 2 {
		t.Fatalf("expected to settle through seq 2, got %+v, %v", page, err)
	}
	if (writeErr == nil && (len(page) != 2 || page[0].Seq != 1)) || (writeErr != nil && len(page) != 1) {
		t.Fatalf("settled transcript %+v did not match winning outcome: %v", page, writeErr)
	}
}

func TestSettlementSignalsWhenConversationNeedsAnotherBatch(t *testing.T) {
	s, conv := testStore(t)
	ctx := context.Background()
	const lastSeq = settlementSequenceBatch + 1
	if err := s.InsertMessage(ctx, msg(conv, lastSeq, "last")); err != nil {
		t.Fatal(err)
	}
	if more, err := s.settleSequenceBatch(ctx, conv, 0); err != nil || !more {
		t.Fatalf("full batch should signal another pass: %t, %v", more, err)
	}
	if err := s.InsertMessage(ctx, msg(conv, settlementSequenceBatch, "late")); !errors.Is(err, ErrSeqAborted) {
		t.Fatalf("bulk settlement must fence the last aborted seq: %v", err)
	}
	if more, err := s.settleSequenceBatch(ctx, conv, 0); err != nil || more {
		t.Fatalf("remaining batch should conclude this pass: %t, %v", more, err)
	}
	if page, err := s.ListSettledMessages(ctx, conv, 0, 10); err != nil || len(page) != 1 || page[0].Seq != lastSeq {
		t.Fatalf("want settled message at seq %d, got %+v, %v", lastSeq, page, err)
	}
}
