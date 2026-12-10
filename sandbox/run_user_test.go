package sandbox

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
)

func TestExecUserSetsTheRunField(t *testing.T) {
	runHandler := &dataPlaneRunTestHandler{t: t}
	engine := &routingEngineHandler{sessionID: "session-1", hostRunsAsUser: true}
	session := newSecretsTestSession(t, engine, runHandler)
	ctx := context.Background()
	if _, err := session.Exec(ctx, "id", WithUser("root")); err != nil {
		t.Fatalf("exec as root: %v", err)
	}
	if _, err := session.Exec(ctx, "id"); err != nil {
		t.Fatalf("exec: %v", err)
	}
	if _, err := session.Command([]string{"id"}, RunOptions{User: "dev"}).Exec(ctx); err != nil {
		t.Fatalf("command as dev: %v", err)
	}
	stream, err := session.Stream(ctx, "id", WithUser("root"))
	if err != nil {
		t.Fatalf("stream as root: %v", err)
	}
	if _, err := stream.Wait(); err != nil {
		t.Fatalf("stream wait: %v", err)
	}
	if _, err := session.Exec(ctx, "id", WithPrivileged()); err != nil {
		t.Fatalf("exec privileged: %v", err)
	}
	if _, err := session.Exec(ctx, "id", WithPrivileged(), WithUser("root")); err != nil {
		t.Fatalf("exec privileged as root: %v", err)
	}

	if got := engine.renewals.Load(); got != 1 {
		t.Errorf("renewed the credential %d times; want once, after the create-time credential said no", got)
	}
	runHandler.mu.Lock()
	defer runHandler.mu.Unlock()
	type sent struct {
		user       string
		privileged bool
	}
	want := []sent{{"root", false}, {"", false}, {"dev", false}, {"root", false}, {"", true}, {"root", true}}
	if len(runHandler.starts) != len(want) {
		t.Fatalf("expected %d Run starts, got %d", len(want), len(runHandler.starts))
	}
	for i, start := range runHandler.starts {
		if got := (sent{start.GetUser(), start.GetPrivileged()}); got != want[i] {
			t.Errorf("start %d = %+v, want %+v", i, got, want[i])
		}
	}
}

func TestExecRefusesPrivilegedAsAnotherUserBeforeSending(t *testing.T) {
	runHandler := &dataPlaneRunTestHandler{t: t}
	session := newSecretsTestSession(t, &routingEngineHandler{sessionID: "session-1"}, runHandler)
	_, err := session.Exec(context.Background(), "id", WithPrivileged(), WithUser("tenki"))
	if err == nil || !strings.Contains(err.Error(), "privileged runs as root") {
		t.Fatalf("exec privileged as tenki: err = %v", err)
	}
	_, err = session.Command([]string{"id"}, RunOptions{Privileged: true, User: "tenki"}).Exec(context.Background())
	if err == nil || !strings.Contains(err.Error(), "privileged runs as root") {
		t.Fatalf("command privileged as tenki: err = %v", err)
	}
	runHandler.mu.Lock()
	defer runHandler.mu.Unlock()
	if len(runHandler.starts) != 0 {
		t.Fatalf("a refused run reached the data plane: %d starts", len(runHandler.starts))
	}
}

// A host that predates user runs the command as the session user; the SDK stops it instead of returning its result.
func TestExecUserRefusesAHostThatDoesNotEchoIt(t *testing.T) {
	runHandler := &dataPlaneRunTestHandler{t: t, predatesUser: true}
	session := newSecretsTestSession(t, &routingEngineHandler{sessionID: "session-1", hostRunsAsUser: true}, runHandler)
	_, err := session.Exec(context.Background(), "id", WithUser("root"))
	var unavailable *CapabilityUnavailableError
	if !errors.As(err, &unavailable) || !strings.Contains(err.Error(), "does not support running commands as a user") {
		t.Fatalf("exec as root on an old host: err = %v", err)
	}
	if _, err := session.Exec(context.Background(), "id"); err != nil {
		t.Fatalf("exec without user on an old host: %v", err)
	}
}

// A host the engine reports as predating user is refused before the Run opens, so nothing runs as the session user.
func TestExecUserRefusesAnUnsupportedHostBeforeRunning(t *testing.T) {
	runHandler := &dataPlaneRunTestHandler{t: t}
	session := newSecretsTestSession(t, &routingEngineHandler{sessionID: "session-1"}, runHandler)
	_, err := session.Exec(context.Background(), "id", WithUser("root"))
	var unavailable *CapabilityUnavailableError
	if !errors.As(err, &unavailable) || !strings.Contains(err.Error(), "does not support running commands as a user") {
		t.Fatalf("exec as root on an unsupported host: err = %v", err)
	}
	runHandler.mu.Lock()
	starts := len(runHandler.starts)
	runHandler.mu.Unlock()
	if starts != 0 {
		t.Fatalf("a refused run reached the data plane: %d starts", starts)
	}
	if _, err := session.Exec(context.Background(), "id"); err != nil {
		t.Fatalf("exec without user: %v", err)
	}
}

// Each named-user run follows the host's answer on the credential it renews, so a failed lookup refuses only until a
// renewal says yes again, and privileged runs without a user never wait on it.
func TestExecUserFollowsTheHostAnswerOfEachRenewal(t *testing.T) {
	runHandler := &dataPlaneRunTestHandler{t: t}
	engine := &routingEngineHandler{sessionID: "session-1", hostAnswers: []bool{true, false, false, false, true}}
	session := newSecretsTestSession(t, engine, runHandler)
	ctx := context.Background()
	var unavailable *CapabilityUnavailableError

	if _, err := session.Exec(ctx, "id", WithUser("root")); err != nil {
		t.Fatalf("call 1, exec as root after a renewal that says yes: %v", err)
	}
	if err := session.renewDataPlaneCredential(ctx); err != nil {
		t.Fatalf("background renewal: %v", err)
	}
	if _, err := session.Exec(ctx, "id", WithUser("dev")); !errors.As(err, &unavailable) {
		t.Fatalf("call 2, exec as dev after two renewals that say no: err = %v", err)
	}
	if _, err := session.Exec(ctx, "id", WithPrivileged()); err != nil {
		t.Fatalf("privileged exec while the host says no: %v", err)
	}
	if _, err := session.Exec(ctx, "id", WithUser("root")); !errors.As(err, &unavailable) {
		t.Fatalf("call 3, exec as root after a renewal that says no: err = %v", err)
	}
	if _, err := session.Exec(ctx, "id", WithUser("dev")); err != nil {
		t.Fatalf("call 4, exec as dev after a renewal that says yes again: %v", err)
	}

	if got := engine.renewals.Load(); got != 5 {
		t.Errorf("renewed the credential %d times; want 5", got)
	}
	runHandler.mu.Lock()
	defer runHandler.mu.Unlock()
	type sent struct {
		user       string
		privileged bool
	}
	want := []sent{{"root", false}, {"", true}, {"dev", false}}
	if len(runHandler.starts) != len(want) {
		t.Fatalf("expected %d Run starts, got %d", len(want), len(runHandler.starts))
	}
	for i, start := range runHandler.starts {
		if got := (sent{start.GetUser(), start.GetPrivileged()}); got != want[i] {
			t.Errorf("start %d = %+v, want %+v", i, got, want[i])
		}
	}
}

// A released handle reports the release, with or without a user, instead of an unsupported host.
func TestExecUserOnAReleasedSessionReportsTheRelease(t *testing.T) {
	session := newSecretsTestSession(t, &routingEngineHandler{sessionID: "session-1", hostRunsAsUser: true}, &dataPlaneRunTestHandler{t: t})
	session.Release()
	_, withoutUser := session.Exec(context.Background(), "id")
	_, withUser := session.Exec(context.Background(), "id", WithUser("root"))
	if withUser == nil || withoutUser == nil || withUser.Error() != withoutUser.Error() {
		t.Fatalf("released session: exec as root err = %v; exec without user err = %v", withUser, withoutUser)
	}
}

// A run the host started as the session user is killed outright, not left to the stream teardown.
func TestExecUserKillsARunTheHostStartedAsTheSessionUser(t *testing.T) {
	runHandler := &dataPlaneRunTestHandler{t: t, predatesUser: true, requireSignal: true}
	session := newSecretsTestSession(t, &routingEngineHandler{sessionID: "session-1", hostRunsAsUser: true}, runHandler)
	_, err := session.Exec(context.Background(), "id", WithUser("root"))
	var unavailable *CapabilityUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("exec as root on an old host: err = %v", err)
	}
	runHandler.mu.Lock()
	defer runHandler.mu.Unlock()
	if len(runHandler.signals) != 1 || runHandler.signals[0] != sandboxv1.RunSignal_SIG_KILL {
		t.Fatalf("signals sent before the refusal = %v; want one SIG_KILL", runHandler.signals)
	}
	runHandler.predatesUser, runHandler.requireSignal = false, false
	runHandler.mu.Unlock()
	if _, err := session.Exec(context.Background(), "id"); err != nil {
		t.Fatalf("exec after a refused run: %v", err)
	}
	runHandler.mu.Lock()
}

// A host that ignores the SIGKILL cannot hold the refusal past the bounded wait.
func TestExecUserStopsWaitingForAHostThatIgnoresTheKill(t *testing.T) {
	previous := refusedRunStopTimeout
	refusedRunStopTimeout = 200 * time.Millisecond
	t.Cleanup(func() { refusedRunStopTimeout = previous })
	runHandler := &dataPlaneRunTestHandler{t: t, predatesUser: true, requireSignal: true, ignoresKill: true}
	session := newSecretsTestSession(t, &routingEngineHandler{sessionID: "session-1", hostRunsAsUser: true}, runHandler)
	started := time.Now()
	_, err := session.Exec(context.Background(), "id", WithUser("root"))
	var unavailable *CapabilityUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("exec as root on a host that ignores the kill: err = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("the refusal waited %s for a host that ignores the kill", elapsed)
	}
	runHandler.mu.Lock()
	signals := append([]sandboxv1.RunSignal_Sig(nil), runHandler.signals...)
	runHandler.predatesUser, runHandler.requireSignal, runHandler.ignoresKill = false, false, false
	runHandler.mu.Unlock()
	if len(signals) != 1 || signals[0] != sandboxv1.RunSignal_SIG_KILL {
		t.Fatalf("signals = %v; want one SIG_KILL", signals)
	}
	if _, err := session.Exec(context.Background(), "id"); err != nil {
		t.Fatalf("exec after a refused run: %v", err)
	}
}

// The caller's context bounds the wait for a refused run too, not only refusedRunStopTimeout.
func TestExecUserRefusalHonoursTheCallerContext(t *testing.T) {
	previous := refusedRunStopTimeout
	refusedRunStopTimeout = 10 * time.Second
	t.Cleanup(func() { refusedRunStopTimeout = previous })
	runHandler := &dataPlaneRunTestHandler{t: t, predatesUser: true, requireSignal: true, ignoresKill: true}
	session := newSecretsTestSession(t, &routingEngineHandler{sessionID: "session-1", hostRunsAsUser: true}, runHandler)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := session.Exec(ctx, "id", WithUser("root"))
	if err == nil {
		t.Fatal("exec as root on a host that ignores the kill succeeded")
	}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("the refusal waited %s after the caller's context ended", elapsed)
	}
	runHandler.mu.Lock()
	runHandler.predatesUser, runHandler.requireSignal, runHandler.ignoresKill = false, false, false
	runHandler.mu.Unlock()
}

func TestFileCallsWithAUserRefuseAnUnsupportedHost(t *testing.T) {
	session := newSecretsTestSession(t, &routingEngineHandler{sessionID: "session-1"}, &dataPlaneRunTestHandler{t: t})
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"read":  func() error { _, err := session.ReadFile(ctx, "a", WithUser("root")); return err },
		"write": func() error { return session.WriteFile(ctx, "a", []byte("x"), WithUser("root")) },
		"stat":  func() error { _, err := session.Stat(ctx, "a", WithUser("root")); return err },
		"list":  func() error { _, err := session.List(ctx, "/", ListOptions{User: "root"}); return err },
	} {
		var unavailable *CapabilityUnavailableError
		if err := call(); !errors.As(err, &unavailable) || !strings.Contains(err.Error(), "does not support file calls as a user") {
			t.Fatalf("%s as root on an unsupported host: err = %v", name, err)
		}
	}
}

// File calls on one session switch accounts call by call: each sends its own user, and one without a user sends none.
func TestFileCallsWithAUserSendEachCallsUser(t *testing.T) {
	dataPlane := &fileUserDataPlane{}
	session := newSecretsTestSession(t, &routingEngineHandler{sessionID: "session-1", hostFilesAsUser: true}, dataPlane)
	ctx := context.Background()
	steps := []struct {
		name string
		call func() error
	}{
		{"write as dev", func() error { return session.WriteFile(ctx, "a", []byte("x"), WithUser("dev")) }},
		{"stream read as dev", func() error {
			r, err := session.ReadFileStream(ctx, "a", WithUser("dev"))
			if err != nil {
				return err
			}
			defer r.Close()
			_, err = io.ReadAll(r)
			return err
		}},
		{"stat as root", func() error { _, err := session.Stat(ctx, "a", WithUser("root")); return err }},
		{"list as root", func() error { _, err := session.List(ctx, "/", ListOptions{User: "root"}); return err }},
		{"mkdir as dev", func() error { return session.Mkdir(ctx, "d", WithUser("dev")) }},
		{"stream write as root", func() error {
			return session.WriteFileStream(ctx, "b", bytes.NewReader([]byte("y")), WithUser("root"))
		}},
		{"remove as dev", func() error { return session.Remove(ctx, "d", WithUser("dev")) }},
		{"read without user", func() error { _, err := session.ReadFile(ctx, "a"); return err }},
	}
	for _, step := range steps {
		if err := step.call(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
	}

	want := []string{"write dev", "read_stream dev", "stat root", "list root", "mkdir dev", "write_stream root", "remove dev", "read "}
	dataPlane.mu.Lock()
	defer dataPlane.mu.Unlock()
	if strings.Join(dataPlane.calls, ", ") != strings.Join(want, ", ") {
		t.Fatalf("file calls sent = %q, want %q", dataPlane.calls, want)
	}
}

type fileUserDataPlane struct {
	sandboxv1connect.UnimplementedSandboxSessionDataPlaneServiceHandler
	mu    sync.Mutex
	calls []string
}

func (d *fileUserDataPlane) record(operation, user string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, operation+" "+user)
}

func (d *fileUserDataPlane) WriteFile(_ context.Context, req *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceWriteFileRequest]) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceWriteFileResponse], error) {
	d.record("write", req.Msg.GetRequest().GetUser())
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileResponse{Response: &sandboxv1.WriteFileResponse{SizeBytes: int64(len(req.Msg.GetRequest().GetContent()))}}), nil
}

func (d *fileUserDataPlane) ReadFile(_ context.Context, req *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceReadFileRequest]) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceReadFileResponse], error) {
	d.record("read", req.Msg.GetRequest().GetUser())
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceReadFileResponse{Response: &sandboxv1.ReadFileResponse{Content: []byte("x")}}), nil
}

func (d *fileUserDataPlane) ReadFileStream(_ context.Context, req *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamRequest], stream *connect.ServerStream[sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamResponse]) error {
	d.record("read_stream", req.Msg.GetRequest().GetUser())
	return stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamResponse{Response: &sandboxv1.ReadFileStreamResponse{Data: []byte("x"), Eof: true}})
}

func (d *fileUserDataPlane) WriteFileStream(_ context.Context, stream *connect.ClientStream[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest]) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse], error) {
	written := 0
	for stream.Receive() {
		frame := stream.Msg().GetFrame()
		if start := frame.GetStart(); start != nil {
			d.record("write_stream", start.GetUser())
		}
		written += len(frame.GetData())
	}
	if err := stream.Err(); err != nil {
		return nil, err
	}
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse{Response: &sandboxv1.WriteFileStreamResponse{BytesWritten: int64(written)}}), nil
}

func (d *fileUserDataPlane) Stat(_ context.Context, req *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceStatRequest]) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceStatResponse], error) {
	if req.Header().Get(dataPlaneProbeHeader) == "" && req.Msg.GetRequest().GetPath() != "/home/tenki" {
		d.record("stat", req.Msg.GetRequest().GetUser())
	}
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceStatResponse{Response: &sandboxv1.StatResponse{Exists: true}}), nil
}

func (d *fileUserDataPlane) List(_ context.Context, req *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceListRequest]) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceListResponse], error) {
	d.record("list", req.Msg.GetRequest().GetUser())
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceListResponse{Response: &sandboxv1.ListResponse{}}), nil
}

func (d *fileUserDataPlane) Mkdir(_ context.Context, req *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceMkdirRequest]) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceMkdirResponse], error) {
	d.record("mkdir", req.Msg.GetRequest().GetUser())
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceMkdirResponse{Response: &sandboxv1.MkdirResponse{}}), nil
}

func (d *fileUserDataPlane) Remove(_ context.Context, req *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceRemoveRequest]) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceRemoveResponse], error) {
	d.record("remove", req.Msg.GetRequest().GetUser())
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceRemoveResponse{Response: &sandboxv1.RemoveResponse{}}), nil
}
