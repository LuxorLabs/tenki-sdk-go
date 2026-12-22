package sandbox

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
)

// fixedErrCredentialEngine fails every CreateSessionCredential with a fixed error.
type fixedErrCredentialEngine struct {
	sandboxv1connect.UnimplementedSandboxServiceHandler
	err   error
	calls atomic.Int32
}

func (h *fixedErrCredentialEngine) CreateSessionCredential(
	_ context.Context,
	_ *connect.Request[sandboxv1.CreateSessionCredentialRequest],
) (*connect.Response[sandboxv1.CreateSessionCredentialResponse], error) {
	h.calls.Add(1)
	return nil, h.err
}

func newRenewalLoopTestSession(t *testing.T, mintErr error) (*Session, *fixedErrCredentialEngine) {
	t.Helper()
	engine := &fixedErrCredentialEngine{err: mintErr}
	session := &Session{client: newMemoryTestClient(t, engine, nil), ID: "session-1"}
	// Near-future expiry so the first renewal fires within ~10ms.
	session.dataPlaneExpiresAt = time.Now().Add(20 * time.Millisecond)
	return session, engine
}

// A session terminated elsewhere must not leave its renewal goroutine spinning
// forever — the loop must exit on fatal (non-recoverable) mint errors so the
// goroutine and its data-plane transport become collectable. Regression for
// CLO-3609 (the OOM: orphaned sessions retried CreateSessionCredential forever).
func TestCredentialRenewalLoopStopsOnFatalError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
	}{
		{"session not found", connect.NewError(connect.CodeNotFound, errors.New("session not found"))},
		{"session terminated", connect.NewError(connect.CodeFailedPrecondition, errors.New("session terminated"))},
		{"session paused", connect.NewError(connect.CodeFailedPrecondition, errors.New("session not RUNNING (state=PAUSED)"))},
		{"unauthorized", connect.NewError(connect.CodeUnauthenticated, errors.New("token revoked"))},
		{"permission denied", connect.NewError(connect.CodePermissionDenied, errors.New("forbidden"))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				session, engine := newRenewalLoopTestSession(t, tc.err)
				// Cancel on the way out so a loop that ignores the fatal error cannot keep the bubble alive.
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan struct{})
				go func() {
					session.credentialRenewalLoop(ctx)
					close(done)
				}()
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Fatalf("renewal loop did not stop on fatal error (calls=%d)", engine.calls.Load())
				}
			})
		})
	}
}

// Transient / not-yet-ready mint failures must keep the loop alive.
func TestCredentialRenewalLoopRetriesTransientError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
	}{
		{"unavailable", connect.NewError(connect.CodeUnavailable, errors.New("edge temporarily down"))},
		{"not ready", connect.NewError(connect.CodeFailedPrecondition, errors.New("session not ready"))},
		{"creating", connect.NewError(connect.CodeFailedPrecondition, errors.New("session not RUNNING (state=CREATING)"))},
		{"resuming", connect.NewError(connect.CodeFailedPrecondition, errors.New("session not RUNNING (state=RESUMING)"))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				session, _ := newRenewalLoopTestSession(t, tc.err)
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})
				go func() {
					session.credentialRenewalLoop(ctx)
					close(done)
				}()
				// Still running after a window — a transient error is not fatal.
				select {
				case <-done:
					cancel()
					t.Fatal("renewal loop stopped on a transient error")
				case <-time.After(400 * time.Millisecond):
				}
				// And it must unwind promptly once cancelled.
				cancel()
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Fatal("renewal loop did not stop on context cancel")
				}
			})
		})
	}
}
