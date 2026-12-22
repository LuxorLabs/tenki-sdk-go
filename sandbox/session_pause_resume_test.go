package sandbox

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

// lifecycleHandler scripts PauseSession and ResumeSession replies; the last resume entry repeats once exhausted.
type lifecycleHandler struct {
	waitResumedHandler
	pauseState  sandboxv1.SessionState
	pauseAsync  atomic.Bool
	resumeErrs  []error
	resumeCalls atomic.Int32
	pollErrs    []error
	pollCalls   atomic.Int32
}

func (h *lifecycleHandler) GetSession(ctx context.Context, req *connect.Request[sandboxv1.GetSessionRequest]) (*connect.Response[sandboxv1.GetSessionResponse], error) {
	if call := int(h.pollCalls.Add(1)) - 1; call < len(h.pollErrs) && h.pollErrs[call] != nil {
		return nil, h.pollErrs[call]
	}
	return h.waitResumedHandler.GetSession(ctx, req)
}

func (h *lifecycleHandler) PauseSession(_ context.Context, req *connect.Request[sandboxv1.PauseSessionRequest]) (*connect.Response[sandboxv1.PauseSessionResponse], error) {
	h.pauseAsync.Store(req.Msg.GetAsync())
	return connect.NewResponse(&sandboxv1.PauseSessionResponse{Session: &sandboxv1.SandboxSession{
		Id:        waitResumedTestSessionID,
		State:     h.pauseState,
		OwnerType: "SERVICE",
		OwnerId:   "self",
	}}), nil
}

func (h *lifecycleHandler) ResumeSession(context.Context, *connect.Request[sandboxv1.ResumeSessionRequest]) (*connect.Response[sandboxv1.ResumeSessionResponse], error) {
	call := min(int(h.resumeCalls.Add(1))-1, len(h.resumeErrs)-1)
	if call >= 0 && h.resumeErrs[call] != nil {
		return nil, h.resumeErrs[call]
	}
	return connect.NewResponse(&sandboxv1.ResumeSessionResponse{Session: &sandboxv1.SandboxSession{
		Id:        waitResumedTestSessionID,
		State:     sandboxv1.SessionState_SESSION_STATE_RUNNING,
		OwnerType: "SERVICE",
		OwnerId:   "self",
	}}), nil
}

func newLifecycleSession(client *Client, state sandboxv1.SessionState) *Session {
	return newSession(client, &sandboxv1.SandboxSession{
		Id:        waitResumedTestSessionID,
		State:     state,
		OwnerType: "SERVICE",
		OwnerId:   "self",
	})
}

func errPausedSourceTearingDown() error {
	return connect.NewError(connect.CodeUnavailable, errors.New("paused source is still being torn down, retry shortly"))
}

func shrinkResumeRetry(t *testing.T, budget, initial, maxDelay time.Duration) {
	t.Helper()
	prevBudget, prevInitial, prevMax := resumeRetryBudget, resumeRetryInitialDelay, resumeRetryMaxDelay
	resumeRetryBudget, resumeRetryInitialDelay, resumeRetryMaxDelay = budget, initial, maxDelay
	t.Cleanup(func() {
		resumeRetryBudget, resumeRetryInitialDelay, resumeRetryMaxDelay = prevBudget, prevInitial, prevMax
	})
}

func TestPauseRequestsAsyncAndPollsUntilPaused(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		handler := &lifecycleHandler{
			pauseState: sandboxv1.SessionState_SESSION_STATE_PAUSING,
			waitResumedHandler: waitResumedHandler{states: []sandboxv1.SessionState{
				sandboxv1.SessionState_SESSION_STATE_PAUSING,
				sandboxv1.SessionState_SESSION_STATE_PAUSED,
			}},
		}
		client := newMemoryTestClient(t, handler, nil)

		session := newLifecycleSession(client, sandboxv1.SessionState_SESSION_STATE_RUNNING)
		if err := session.Pause(context.Background()); err != nil {
			t.Fatalf("Pause: %v", err)
		}
		if !handler.pauseAsync.Load() {
			t.Fatal("Pause sent async=false and held the RPC open")
		}
		if session.State != SessionStatePaused || handler.getCalls.Load() != 2 {
			t.Fatalf("state = %s after %d polls, want PAUSED after 2", session.State, handler.getCalls.Load())
		}
	})
}

func TestPauseSkipsPollingWhenHostPausedSynchronously(t *testing.T) {
	t.Parallel()

	handler := &lifecycleHandler{
		pauseState:         sandboxv1.SessionState_SESSION_STATE_PAUSED,
		waitResumedHandler: waitResumedHandler{states: []sandboxv1.SessionState{sandboxv1.SessionState_SESSION_STATE_RUNNING}},
	}
	server, client := newWaitSessionTestServer(t, handler)
	defer server.Close()

	session := newLifecycleSession(client, sandboxv1.SessionState_SESSION_STATE_RUNNING)
	if err := session.Pause(context.Background()); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	if session.State != SessionStatePaused || handler.getCalls.Load() != 0 {
		t.Fatalf("state = %s after %d polls, want PAUSED without polling", session.State, handler.getCalls.Load())
	}
}

func TestPauseSurfacesRollbackAsPauseFailed(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		handler := &lifecycleHandler{
			pauseState: sandboxv1.SessionState_SESSION_STATE_PAUSING,
			waitResumedHandler: waitResumedHandler{states: []sandboxv1.SessionState{
				sandboxv1.SessionState_SESSION_STATE_PAUSING,
				sandboxv1.SessionState_SESSION_STATE_RUNNING,
			}},
		}
		client := newMemoryTestClient(t, handler, nil)

		err := newLifecycleSession(client, sandboxv1.SessionState_SESSION_STATE_RUNNING).Pause(context.Background())
		if !errors.Is(err, ErrPauseFailed) {
			t.Fatalf("Pause error = %v, want ErrPauseFailed", err)
		}
	})
}

func TestPauseKeepsPollingThroughTransientUnavailable(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		handler := &lifecycleHandler{
			pauseState:         sandboxv1.SessionState_SESSION_STATE_PAUSING,
			pollErrs:           []error{connect.NewError(connect.CodeUnavailable, errors.New("HTTP status 503 Service Unavailable"))},
			waitResumedHandler: waitResumedHandler{states: []sandboxv1.SessionState{sandboxv1.SessionState_SESSION_STATE_PAUSED}},
		}
		client := newMemoryTestClient(t, handler, nil)

		session := newLifecycleSession(client, sandboxv1.SessionState_SESSION_STATE_RUNNING)
		if err := session.Pause(context.Background()); err != nil {
			t.Fatalf("Pause: %v", err)
		}
		if session.State != SessionStatePaused || handler.pollCalls.Load() != 2 {
			t.Fatalf("state = %s after %d polls, want PAUSED after 2", session.State, handler.pollCalls.Load())
		}
	})
}

func TestPauseFailsOnNonTransientPollError(t *testing.T) {
	t.Parallel()

	handler := &lifecycleHandler{
		pauseState:         sandboxv1.SessionState_SESSION_STATE_PAUSING,
		pollErrs:           []error{connect.NewError(connect.CodePermissionDenied, errors.New("denied"))},
		waitResumedHandler: waitResumedHandler{states: []sandboxv1.SessionState{sandboxv1.SessionState_SESSION_STATE_PAUSED}},
	}
	server, client := newWaitSessionTestServer(t, handler)
	defer server.Close()

	err := newLifecycleSession(client, sandboxv1.SessionState_SESSION_STATE_RUNNING).Pause(context.Background())
	if !errors.Is(err, ErrPermissionDenied) || handler.pollCalls.Load() != 1 {
		t.Fatalf("Pause error = %v after %d polls, want ErrPermissionDenied after 1", err, handler.pollCalls.Load())
	}
}

func TestWaitTerminalStateReturnsSessionTerminated(t *testing.T) {
	t.Parallel()

	server, client := newWaitSessionTestServer(t, &waitSessionHandler{terminalError: "guest agent: connection reset by peer"})
	defer server.Close()
	session := newSession(client, &sandboxv1.SandboxSession{Id: "session-1", State: sandboxv1.SessionState_SESSION_STATE_CREATING})
	err := session.WaitReady(context.Background(), 5*time.Second)
	var terminated *SessionTerminatedError
	if !errors.Is(err, ErrSessionTerminated) || !errors.As(err, &terminated) {
		t.Fatalf("WaitReady error = %#v, want *SessionTerminatedError", err)
	}
	if want := "session entered terminal state: TERMINATED: guest agent: connection reset by peer"; err.Error() != want {
		t.Fatalf("WaitReady error = %q, want %q", err, want)
	}

	pausedServer, pausedClient := newWaitSessionTestServer(t, &waitResumedHandler{states: []sandboxv1.SessionState{
		sandboxv1.SessionState_SESSION_STATE_TERMINATED,
	}})
	defer pausedServer.Close()
	err = newWaitPausedSession(pausedClient).WaitPaused(context.Background(), 5*time.Second)
	if !IsSessionTerminated(err) || err.Error() != "session entered terminal state: TERMINATED" {
		t.Fatalf("WaitPaused error = %v, want session terminated", err)
	}
}

func TestResumeRetriesWhilePausedSourceTearsDown(t *testing.T) {
	shrinkResumeRetry(t, 5*time.Second, 10*time.Millisecond, 20*time.Millisecond)
	handler := &lifecycleHandler{resumeErrs: []error{errPausedSourceTearingDown(), errPausedSourceTearingDown(), nil}}
	server, client := newWaitSessionTestServer(t, handler)
	defer server.Close()

	session := newLifecycleSession(client, sandboxv1.SessionState_SESSION_STATE_PAUSED)
	if err := session.Resume(context.Background()); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if session.State != SessionStateRunning || handler.resumeCalls.Load() != 3 {
		t.Fatalf("state = %s after %d calls, want RUNNING after 3", session.State, handler.resumeCalls.Load())
	}
}

func TestResumeReturnsLastUnavailableAfterBudget(t *testing.T) {
	shrinkResumeRetry(t, 200*time.Millisecond, 10*time.Millisecond, 40*time.Millisecond)
	synctest.Test(t, func(t *testing.T) {
		handler := &lifecycleHandler{resumeErrs: []error{errPausedSourceTearingDown()}}
		client := newMemoryTestClient(t, handler, nil)

		start := time.Now()
		err := newLifecycleSession(client, sandboxv1.SessionState_SESSION_STATE_PAUSED).Resume(context.Background())
		elapsed := time.Since(start)
		var unavailable *UnavailableError
		if !errors.As(err, &unavailable) || !strings.Contains(err.Error(), "torn down") {
			t.Fatalf("Resume error = %v, want the last *UnavailableError", err)
		}
		// Retries at 0, 10, 30, 70, 110, 150, 190 and, capped by the budget, 200ms.
		if calls := handler.resumeCalls.Load(); calls != 8 {
			t.Fatalf("resume calls = %d, want 8 within the budget", calls)
		}
		if elapsed != 200*time.Millisecond {
			t.Fatalf("Resume gave up after %s, want the 200ms budget", elapsed)
		}
	})
}

func TestResumeReturnsOtherErrorsWithoutRetry(t *testing.T) {
	shrinkResumeRetry(t, 5*time.Second, 10*time.Millisecond, 20*time.Millisecond)
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{"not found", connect.NewError(connect.CodeNotFound, errors.New("session not found")), ErrSessionNotFound},
		{"wrong state", connect.NewError(connect.CodeFailedPrecondition, errors.New("cannot resume session in current state RUNNING")), ErrInvalidState},
		{"ssh unavailable", connect.NewError(connect.CodeUnavailable, errors.New("ssh gateway unavailable")), ErrSSHUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := &lifecycleHandler{resumeErrs: []error{tc.err}}
			server, client := newWaitSessionTestServer(t, handler)
			defer server.Close()

			err := newLifecycleSession(client, sandboxv1.SessionState_SESSION_STATE_PAUSED).Resume(context.Background())
			if !errors.Is(err, tc.want) {
				t.Fatalf("Resume error = %v, want %v", err, tc.want)
			}
			if calls := handler.resumeCalls.Load(); calls != 1 {
				t.Fatalf("resume calls = %d, want 1", calls)
			}
			if handler.getCalls.Load() != 0 {
				t.Fatal("Resume refreshed the session after a non-retryable error")
			}
		})
	}
}

func TestResumeHonoursCancellationWhileBackingOff(t *testing.T) {
	shrinkResumeRetry(t, time.Minute, time.Minute, time.Minute)
	synctest.Test(t, func(t *testing.T) {
		handler := &lifecycleHandler{resumeErrs: []error{errPausedSourceTearingDown()}}
		client := newMemoryTestClient(t, handler, nil)

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := newLifecycleSession(client, sandboxv1.SessionState_SESSION_STATE_PAUSED).Resume(ctx)
		if elapsed := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || elapsed != 100*time.Millisecond {
			t.Fatalf("Resume error = %v after %s, want the context deadline at 100ms", err, elapsed)
		}
		if calls := handler.resumeCalls.Load(); calls != 1 {
			t.Fatalf("resume calls = %d, want 1", calls)
		}
	})
}

func TestWaitResumedToleratesTransientPollFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler := &lifecycleHandler{
			pollErrs:           []error{connect.NewError(connect.CodeUnavailable, errors.New("gateway unavailable"))},
			waitResumedHandler: waitResumedHandler{states: []sandboxv1.SessionState{sandboxv1.SessionState_SESSION_STATE_RESUMING, sandboxv1.SessionState_SESSION_STATE_RUNNING}},
		}
		client := newMemoryTestClient(t, handler, nil)
		session := newLifecycleSession(client, sandboxv1.SessionState_SESSION_STATE_PAUSED)
		if err := session.WaitResumed(context.Background(), time.Minute); err != nil {
			t.Fatal(err)
		}
		if session.State != SessionStateRunning || handler.pollCalls.Load() < 3 {
			t.Fatalf("state = %s after %d polls, want RUNNING after a failed poll", session.State, handler.pollCalls.Load())
		}
	})
}
