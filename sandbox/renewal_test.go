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
	"google.golang.org/protobuf/types/known/timestamppb"
)

type renewalSandboxHandler struct {
	sandboxv1connect.UnimplementedSandboxServiceHandler
	calls atomic.Int32
}

func (h *renewalSandboxHandler) CreateSessionCredential(
	_ context.Context,
	req *connect.Request[sandboxv1.CreateSessionCredentialRequest],
) (*connect.Response[sandboxv1.CreateSessionCredentialResponse], error) {
	if got := req.Header().Get(headerAuthorization); got != "Bearer tk_test_api_key" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("missing original auth"))
	}
	n := h.calls.Add(1)
	if n == 2 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("session paused"))
	}
	return connect.NewResponse(&sandboxv1.CreateSessionCredentialResponse{
		Credential: testSessionCredential("renewed", time.Now().Add(60*time.Millisecond)),
	}), nil
}

type renewalDataPlaneHandler struct {
	sandboxv1connect.UnimplementedSandboxSessionDataPlaneServiceHandler
}

func (h *renewalDataPlaneHandler) Run(
	_ context.Context,
	stream *connect.BidiStream[sandboxv1.SandboxSessionDataPlaneServiceRunRequest, sandboxv1.SandboxSessionDataPlaneServiceRunResponse],
) error {
	if got := stream.RequestHeader().Get(dataPlaneCredentialHeader); got != "initial" {
		return connect.NewError(connect.CodeUnauthenticated, errors.New("unexpected session credential"))
	}
	if _, err := stream.Receive(); err != nil {
		return err
	}
	if err := stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceRunResponse{Frame: &sandboxv1.RunResponse{
		Payload: &sandboxv1.RunResponse_Started{Started: &sandboxv1.RunStarted{Pid: 1}},
	}}); err != nil {
		return err
	}
	for i := 0; i < 5; i++ {
		time.Sleep(30 * time.Millisecond)
		if err := stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceRunResponse{Frame: &sandboxv1.RunResponse{
			Payload: &sandboxv1.RunResponse_Stdout{Stdout: []byte("x")},
		}}); err != nil {
			return err
		}
	}
	return stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceRunResponse{Frame: &sandboxv1.RunResponse{
		Payload: &sandboxv1.RunResponse_Exit{Exit: &sandboxv1.RunExit{ExitCode: 0}},
	}})
}

func TestRenewalContinuityAcrossPausedMintRejection(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		engine := &renewalSandboxHandler{}
		client := newMemoryTestClient(t, engine, &renewalDataPlaneHandler{})

		session := &Session{client: client, ID: "session-1"}
		session.configureDataPlane(memoryTestOrigin, testSessionCredential("initial", time.Now().Add(60*time.Millisecond)), false)
		t.Cleanup(session.Release)
		result, err := session.Command([]string{"echo"}).Exec(context.Background())
		if err != nil {
			t.Fatalf("exec: %v", err)
		}
		if got := string(result.Stdout); got != "xxxxx" {
			t.Fatalf("stdout got %q", got)
		}
		synctest.Wait()
		if got := engine.calls.Load(); got < 3 {
			t.Fatalf("renewals got %d, want >=3", got)
		}
	})
}

func testSessionCredential(value string, expiresAt time.Time) *sandboxv1.SessionCredential {
	return &sandboxv1.SessionCredential{
		Credential: value,
		ExpiresAt:  timestamppb.New(expiresAt),
	}
}
