package sandbox

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

const snapshotTestSessionID = "22222222-2222-4222-8222-222222222222"

func newSnapshotTestSession(t *testing.T, h *snapshotHandler) *Session {
	t.Helper()
	return newSession(newSnapshotTestClient(t, h), &sandboxv1.SandboxSession{
		Id: snapshotTestSessionID, State: sandboxv1.SessionState_SESSION_STATE_RUNNING,
	})
}

func TestSessionSnapshotWaitsUntilReady(t *testing.T) {
	t.Parallel()

	h := &snapshotHandler{}
	h.createSnapshotFn = func(req *connect.Request[sandboxv1.CreateSnapshotRequest]) (*connect.Response[sandboxv1.CreateSnapshotResponse], error) {
		if req.Msg.GetSessionId() != snapshotTestSessionID {
			t.Errorf("session id = %q, want %q", req.Msg.GetSessionId(), snapshotTestSessionID)
		}
		if req.Msg.GetName() != "before-migration" {
			t.Errorf("name = %q, want before-migration", req.Msg.GetName())
		}
		if !req.Msg.GetAsync() {
			t.Error("Snapshot did not submit asynchronously before waiting")
		}
		return connect.NewResponse(&sandboxv1.CreateSnapshotResponse{
			Snapshot: &sandboxv1.Snapshot{Id: "snap-001", SessionId: req.Msg.GetSessionId(), State: sandboxv1.SnapshotState_SNAPSHOT_STATE_CREATING},
		}), nil
	}
	h.getSnapshotFn = func(req *connect.Request[sandboxv1.GetSnapshotRequest]) (*connect.Response[sandboxv1.GetSnapshotResponse], error) {
		return connect.NewResponse(&sandboxv1.GetSnapshotResponse{
			Snapshot: &sandboxv1.Snapshot{Id: req.Msg.GetSnapshotId(), SessionId: snapshotTestSessionID, State: sandboxv1.SnapshotState_SNAPSHOT_STATE_READY},
		}), nil
	}

	snapshot, err := newSnapshotTestSession(t, h).Snapshot(context.Background(), SnapshotOptions{Name: "before-migration"})
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snapshot.ID != "snap-001" || snapshot.SessionID != snapshotTestSessionID || !snapshot.State.IsReady() {
		t.Fatalf("unexpected snapshot: %#v", snapshot)
	}
}

func TestSessionSnapshotNoWaitReturnsTheCreatedSnapshot(t *testing.T) {
	t.Parallel()

	h := &snapshotHandler{}
	h.createSnapshotFn = func(req *connect.Request[sandboxv1.CreateSnapshotRequest]) (*connect.Response[sandboxv1.CreateSnapshotResponse], error) {
		if !req.Msg.GetAsync() {
			t.Error("Snapshot with NoWait did not submit asynchronously")
		}
		if req.Msg.Name != nil {
			t.Errorf("name = %q, want unset", req.Msg.GetName())
		}
		return connect.NewResponse(&sandboxv1.CreateSnapshotResponse{
			Snapshot: &sandboxv1.Snapshot{Id: "snap-002", SessionId: req.Msg.GetSessionId(), State: sandboxv1.SnapshotState_SNAPSHOT_STATE_CREATING},
		}), nil
	}
	h.getSnapshotFn = func(*connect.Request[sandboxv1.GetSnapshotRequest]) (*connect.Response[sandboxv1.GetSnapshotResponse], error) {
		t.Error("Snapshot with NoWait polled the snapshot")
		return nil, connect.NewError(connect.CodeInternal, nil)
	}

	snapshot, err := newSnapshotTestSession(t, h).Snapshot(context.Background(), SnapshotOptions{NoWait: true})
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snapshot.ID != "snap-002" || snapshot.SessionID != snapshotTestSessionID {
		t.Fatalf("unexpected snapshot: %#v", snapshot)
	}
}

func TestSessionSnapshotStopsWaitingAfterWaitTimeout(t *testing.T) {
	t.Parallel()

	h := &snapshotHandler{}
	creating := func(id string) *sandboxv1.Snapshot {
		return &sandboxv1.Snapshot{Id: id, SessionId: snapshotTestSessionID, State: sandboxv1.SnapshotState_SNAPSHOT_STATE_CREATING}
	}
	h.createSnapshotFn = func(*connect.Request[sandboxv1.CreateSnapshotRequest]) (*connect.Response[sandboxv1.CreateSnapshotResponse], error) {
		return connect.NewResponse(&sandboxv1.CreateSnapshotResponse{Snapshot: creating("snap-003")}), nil
	}
	h.getSnapshotFn = func(req *connect.Request[sandboxv1.GetSnapshotRequest]) (*connect.Response[sandboxv1.GetSnapshotResponse], error) {
		return connect.NewResponse(&sandboxv1.GetSnapshotResponse{Snapshot: creating(req.Msg.GetSnapshotId())}), nil
	}

	// The context outlives WaitTimeout, so only the option can end the wait this early.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := newSnapshotTestSession(t, h).Snapshot(ctx, SnapshotOptions{WaitTimeout: time.Millisecond})
	if !errors.Is(err, ErrSnapshotWaitTimeout) {
		t.Fatalf("Snapshot error = %v, want ErrSnapshotWaitTimeout", err)
	}
}

func TestSessionSnapshotNegativeWaitTimeoutUsesTheDefault(t *testing.T) {
	t.Parallel()

	h := &snapshotHandler{}
	h.createSnapshotFn = func(req *connect.Request[sandboxv1.CreateSnapshotRequest]) (*connect.Response[sandboxv1.CreateSnapshotResponse], error) {
		return connect.NewResponse(&sandboxv1.CreateSnapshotResponse{
			Snapshot: &sandboxv1.Snapshot{Id: "snap-004", SessionId: req.Msg.GetSessionId(), State: sandboxv1.SnapshotState_SNAPSHOT_STATE_CREATING},
		}), nil
	}
	h.getSnapshotFn = func(req *connect.Request[sandboxv1.GetSnapshotRequest]) (*connect.Response[sandboxv1.GetSnapshotResponse], error) {
		return connect.NewResponse(&sandboxv1.GetSnapshotResponse{
			Snapshot: &sandboxv1.Snapshot{Id: req.Msg.GetSnapshotId(), SessionId: snapshotTestSessionID, State: sandboxv1.SnapshotState_SNAPSHOT_STATE_READY},
		}), nil
	}

	snapshot, err := newSnapshotTestSession(t, h).Snapshot(context.Background(), SnapshotOptions{WaitTimeout: -time.Second})
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if !snapshot.State.IsReady() {
		t.Fatalf("snapshot state = %v, want READY", snapshot.State)
	}
}

func TestSessionSnapshotReturnsCreateErrors(t *testing.T) {
	t.Parallel()

	h := &snapshotHandler{}
	h.createSnapshotFn = func(*connect.Request[sandboxv1.CreateSnapshotRequest]) (*connect.Response[sandboxv1.CreateSnapshotResponse], error) {
		return nil, connect.NewError(connect.CodeFailedPrecondition, nil)
	}

	if _, err := newSnapshotTestSession(t, h).Snapshot(context.Background(), SnapshotOptions{}); err == nil {
		t.Fatal("Snapshot returned no error when create failed")
	}
}
