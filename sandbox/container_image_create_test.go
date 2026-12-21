package sandbox

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

const containerImageBuildID = "01a23a41-a2e7-7abc-a8d4-64154c920c8e"

func imageNotReadyConnectError() error {
	return connect.NewError(connect.CodeFailedPrecondition, errors.New(
		"IMAGE_NOT_READY: the container image is being prepared; follow template build "+containerImageBuildID+" or retry the create"))
}

func containerImageBuildResponse(state sandboxv1.TemplateBuildState, failure *sandboxv1.TemplateBuildFailure) *connect.Response[sandboxv1.GetTemplateBuildResponse] {
	return connect.NewResponse(&sandboxv1.GetTemplateBuildResponse{Build: &sandboxv1.TemplateBuild{
		Id: containerImageBuildID, TemplateId: "template-1", State: state, Failure: failure,
		Events: []*sandboxv1.TemplateBuildEvent{{Event: &sandboxv1.TemplateBuildEvent_Log{
			Log: &sandboxv1.TemplateBuildLogEvent{Phase: "image", Data: "pulled"},
		}}},
	}})
}

func TestCreateWithContainerImageWaitsForTheBuildThenRetries(t *testing.T) {
	var creates atomic.Int32
	h := &controlHandler{}
	h.createSessionFn = func(req *connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
		image := req.Msg.GetContainerImage()
		if image.GetRef() != "python:3.12-slim" || image.GetCredentialId() != "cred-1" || !image.GetFailIfNotReady() {
			t.Fatalf("unexpected container_image: %+v", image)
		}
		if req.Msg.RegistryRef != nil || req.Msg.CpuCores != nil {
			t.Fatalf("expected no registry_ref or default resources, got %+v", req.Msg)
		}
		if creates.Add(1) == 1 {
			return nil, imageNotReadyConnectError()
		}
		return connect.NewResponse(&sandboxv1.CreateSessionResponse{Session: &sandboxv1.SandboxSession{
			Id: "session-1", State: sandboxv1.SessionState_SESSION_STATE_RUNNING,
		}}), nil
	}
	h.getTemplateBuildFn = func(req *connect.Request[sandboxv1.GetTemplateBuildRequest]) (*connect.Response[sandboxv1.GetTemplateBuildResponse], error) {
		if req.Msg.GetBuildId() != containerImageBuildID {
			t.Fatalf("unexpected build id %q", req.Msg.GetBuildId())
		}
		return containerImageBuildResponse(sandboxv1.TemplateBuildState_TEMPLATE_BUILD_STATE_READY, nil), nil
	}
	var events []TemplateBuildEvent
	client := newControlTestClient(t, h)
	session, err := client.Create(context.Background(), WithContainerImage(" python:3.12-slim ", CreateContainerImageOptions{
		Credential:   "cred-1",
		OnBuildEvent: func(event TemplateBuildEvent) error { events = append(events, event); return nil },
	}))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if session.ID != "session-1" || creates.Load() != 2 {
		t.Fatalf("session %q after %d creates", session.ID, creates.Load())
	}
	if len(events) != 1 {
		t.Fatalf("expected one build event, got %d", len(events))
	}
}

func TestCreateWithContainerImageFailIfNotReady(t *testing.T) {
	h := &controlHandler{}
	h.createSessionFn = func(*connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
		return nil, imageNotReadyConnectError()
	}
	h.getTemplateBuildFn = func(*connect.Request[sandboxv1.GetTemplateBuildRequest]) (*connect.Response[sandboxv1.GetTemplateBuildResponse], error) {
		t.Fatal("fail-fast create must not wait for the build")
		return nil, nil
	}
	client := newControlTestClient(t, h)
	_, err := client.Create(context.Background(), WithContainerImage("python:3.12-slim", CreateContainerImageOptions{FailIfNotReady: true}))
	var notReady *ContainerImageNotReadyError
	if !errors.As(err, &notReady) || !errors.Is(err, ErrContainerImageNotReady) {
		t.Fatalf("expected ContainerImageNotReadyError, got %v", err)
	}
	if notReady.BuildID != containerImageBuildID {
		t.Fatalf("unexpected build id %q", notReady.BuildID)
	}
}

func Test_CreateWithInjectionCredentials_ContainerImage(t *testing.T) {
	for _, tt := range []struct {
		name string
		text string
		want error
	}{
		{"When_the_image_is_pending_then_should_retain_the_build_ID", "IMAGE_NOT_READY: follow template build " + containerImageBuildID, ErrContainerImageNotReady},
		{"When_the_image_is_unsupported_then_should_retain_the_code", "IMAGE_NO_SHELL: no shell", ErrContainerImageUnsupported},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := injectionTestClient(t, &injectionHandler{rpcFailure: connect.NewError(connect.CodeFailedPrecondition, errors.New(tt.text+" "+injectionCanary))})
			_, _, err := client.CreateWithInjectionCredentials(t.Context(), []InjectionCredentialInput{injectionTestInput()},
				WithContainerImage("alpine", CreateContainerImageOptions{FailIfNotReady: true}))
			if !errors.Is(err, tt.want) {
				t.Fatalf("got %T, want %v", err, tt.want)
			}
			var rpc *connect.Error
			if !errors.As(err, &rpc) || rpc.Code() != connect.CodeFailedPrecondition || rpc.Message() != "session injection credential operation failed" {
				t.Fatal("expected a sanitized failure cause")
			}
			switch e := err.(type) {
			case *ContainerImageNotReadyError:
				if e.BuildID != containerImageBuildID || e.Message != rpc.Message() {
					t.Fatal("expected a build ID and sanitized message")
				}
			case *ContainerImageError:
				if e.Code != "IMAGE_NO_SHELL" || e.Message != rpc.Message() || e.Build != nil {
					t.Fatal("expected a failure code and sanitized message")
				}
			default:
				t.Fatalf("unexpected error type %T", err)
			}
		})
	}
}

func TestCreateWithContainerImageReturnsTheBuildFailure(t *testing.T) {
	h := &controlHandler{}
	h.createSessionFn = func(*connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
		return nil, imageNotReadyConnectError()
	}
	h.getTemplateBuildFn = func(*connect.Request[sandboxv1.GetTemplateBuildRequest]) (*connect.Response[sandboxv1.GetTemplateBuildResponse], error) {
		return containerImageBuildResponse(sandboxv1.TemplateBuildState_TEMPLATE_BUILD_STATE_FAILED,
			&sandboxv1.TemplateBuildFailure{Code: "IMAGE_NO_SHELL", Message: "the image has no /bin/sh"}), nil
	}
	client := newControlTestClient(t, h)
	_, err := client.Create(context.Background(), WithContainerImage("gcr.io/distroless/static"))
	if !errors.Is(err, ErrContainerImageUnsupported) {
		t.Fatalf("expected ErrContainerImageUnsupported, got %v", err)
	}
}

func TestCreateWithContainerImageRejectsASecondSource(t *testing.T) {
	client := newControlTestClient(t, &controlHandler{})
	_, err := client.Create(context.Background(), WithContainerImage("python:3.12-slim"), WithImage("pub/polyglot:prod"))
	if err == nil || err.Error() != "sandbox: only one of image, container image, snapshot, or template spec may be set" {
		t.Fatalf("unexpected error: %v", err)
	}
}

type imageWaitHandler struct {
	*controlHandler
	deadlines chan time.Duration
}

func (h *imageWaitHandler) GetTemplateBuild(
	ctx context.Context, _ *connect.Request[sandboxv1.GetTemplateBuildRequest],
) (*connect.Response[sandboxv1.GetTemplateBuildResponse], error) {
	deadline, _ := ctx.Deadline()
	h.deadlines <- time.Until(deadline)
	return containerImageBuildResponse(sandboxv1.TemplateBuildState_TEMPLATE_BUILD_STATE_READY, nil), nil
}

func Test_Create_ContainerImageWaitBudget(t *testing.T) {
	for _, tt := range []struct {
		name    string
		timeout time.Duration
		want    time.Duration
	}{
		{"When_timeout_is_omitted_then_should_allow_an_hour", 0, time.Hour},
		{"When_timeout_is_short_then_should_bound_the_build", 10 * time.Second, 10 * time.Second},
		{"When_timeout_is_long_then_should_cap_the_build", 2 * time.Hour, time.Hour},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := &imageWaitHandler{controlHandler: &controlHandler{}, deadlines: make(chan time.Duration, 2)}
			var calls atomic.Int32
			h.createSessionFn = func(*connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
				if calls.Add(1) < 3 {
					return nil, imageNotReadyConnectError()
				}
				return connect.NewResponse(&sandboxv1.CreateSessionResponse{
					Session: &sandboxv1.SandboxSession{Id: "sandbox-1", State: sandboxv1.SessionState_SESSION_STATE_RUNNING},
				}), nil
			}
			opts := []CreateOption{WithContainerImage("alpine")}
			if tt.timeout != 0 {
				opts = append(opts, WithWaitTimeout(tt.timeout))
			}
			session, err := newControlTestClient(t, h).Create(t.Context(), opts...)
			if err != nil {
				t.Fatal(err)
			}
			if session.ID != "sandbox-1" || len(h.deadlines) != 2 {
				t.Fatalf("session %s, waits %d", session.ID, len(h.deadlines))
			}
			for range 2 {
				d := <-h.deadlines
				if d < tt.want-5*time.Second || d > tt.want+time.Second {
					t.Fatalf("deadline in %v, want %v", d, tt.want)
				}
			}
		})
	}
}
