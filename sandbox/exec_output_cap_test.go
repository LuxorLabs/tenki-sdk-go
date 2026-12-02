package sandbox

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
)

// scriptedRunHandler answers Run with a started frame followed by fixed frames.
type scriptedRunHandler struct {
	sandboxv1connect.UnimplementedSandboxSessionDataPlaneServiceHandler
	frames []*sandboxv1.RunResponse
	starts atomic.Int32
}

func (h *scriptedRunHandler) Run(
	_ context.Context,
	stream *connect.BidiStream[sandboxv1.SandboxSessionDataPlaneServiceRunRequest, sandboxv1.SandboxSessionDataPlaneServiceRunResponse],
) error {
	if _, err := stream.Receive(); err != nil {
		return err
	}
	h.starts.Add(1)
	started := &sandboxv1.RunResponse{Payload: &sandboxv1.RunResponse_Started{Started: &sandboxv1.RunStarted{Pid: 42}}}
	for _, frame := range append([]*sandboxv1.RunResponse{started}, h.frames...) {
		if err := stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceRunResponse{Frame: frame}); err != nil {
			return err
		}
	}
	return nil
}

func newScriptedRunSession(t *testing.T, frames ...*sandboxv1.RunResponse) (*scriptedRunHandler, *Session) {
	t.Helper()
	handler := &scriptedRunHandler{frames: frames}
	mux := http.NewServeMux()
	path, svc := sandboxv1connect.NewSandboxSessionDataPlaneServiceHandler(handler)
	mux.Handle(path, svc)
	server := httptest.NewUnstartedServer(mux)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	session := newStreamTestSession(newStreamTestClient(t, &streamTestHandler{}), server.URL)
	t.Cleanup(session.Release)
	return handler, session
}

// cappedOutputFrames sends 11 stdout bytes across a chunk that crosses an 8-byte cap and exactly 8 stderr bytes.
func cappedOutputFrames() []*sandboxv1.RunResponse {
	return []*sandboxv1.RunResponse{
		stdoutFrame("hello"),
		stderrFrame("abc"),
		stdoutFrame(" world"),
		stderrFrame("defgh"),
		exitFrame(&sandboxv1.RunExit{ExitCode: 0}),
	}
}

func TestRunHandleCapsRetainedOutputButStreamsEverything(t *testing.T) {
	stream := &frameStream{frames: cappedOutputFrames(), block: make(chan struct{})}
	t.Cleanup(func() { close(stream.block) })
	h := &RunHandle{stream: stream, waitCh: make(chan *Result, 1), errCh: make(chan error, 1)}
	stdoutR, stdoutW := io.Pipe()
	stderrR, stderrW := io.Pipe()
	var streamedOut, streamedErr []byte
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); streamedOut, _ = io.ReadAll(stdoutR) }()
	go func() { defer wg.Done(); streamedErr, _ = io.ReadAll(stderrR) }()
	go h.pumpResponses(stdoutW, stderrW, false, 8)

	result, err := h.Wait()
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if string(result.Stdout) != "hello wo" || !result.StdoutTruncated {
		t.Fatalf("stdout = %q truncated=%v, want first 8 bytes and truncated", result.Stdout, result.StdoutTruncated)
	}
	if string(result.Stderr) != "abcdefgh" || result.StderrTruncated {
		t.Fatalf("stderr = %q truncated=%v, want exactly 8 bytes and not truncated", result.Stderr, result.StderrTruncated)
	}
	if string(streamedOut) != "hello world" || string(streamedErr) != "abcdefgh" {
		t.Fatalf("streamed %q, %q, want every byte", streamedOut, streamedErr)
	}
}

func TestExecMaxOutputBytesCapsResultAndOutputs(t *testing.T) {
	t.Parallel()

	_, session := newScriptedRunSession(t, cappedOutputFrames()...)
	var seen [2][]byte
	result, err := session.Exec(t.Context(), "noisy", WithMaxOutputBytes(8), WithOnOutput(func(output Output) {
		i := 0
		if output.IsStderr {
			i = 1
		}
		seen[i] = append(seen[i], output.Data...)
	}))
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if string(seen[0]) != "hello world" || string(seen[1]) != "abcdefgh" {
		t.Fatalf("callback saw %q, %q, want every chunk", seen[0], seen[1])
	}
	if string(result.Stdout) != "hello wo" || !result.StdoutTruncated {
		t.Fatalf("stdout = %q truncated=%v, want first 8 bytes and truncated", result.Stdout, result.StdoutTruncated)
	}
	if string(result.Stderr) != "abcdefgh" || result.StderrTruncated {
		t.Fatalf("stderr = %q truncated=%v, want exactly 8 bytes and not truncated", result.Stderr, result.StderrTruncated)
	}
	var retained [2][]byte
	for _, output := range result.Outputs {
		i := 0
		if output.IsStderr {
			i = 1
		}
		if len(output.Data) == 0 {
			t.Fatal("Outputs kept an empty chunk")
		}
		retained[i] = append(retained[i], output.Data...)
	}
	if !bytes.Equal(retained[0], result.Stdout) || !bytes.Equal(retained[1], result.Stderr) {
		t.Fatalf("Outputs hold %q, %q, want only the retained bytes", retained[0], retained[1])
	}
}

func TestExecWithoutMaxOutputBytesKeepsEverything(t *testing.T) {
	t.Parallel()

	_, session := newScriptedRunSession(t, cappedOutputFrames()...)
	result, err := session.Exec(t.Context(), "noisy")
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if string(result.Stdout) != "hello world" || string(result.Stderr) != "abcdefgh" {
		t.Fatalf("output = %q, %q, want everything", result.Stdout, result.Stderr)
	}
	if result.StdoutTruncated || result.StderrTruncated || len(result.Outputs) != 4 {
		t.Fatalf("truncated=%v/%v outputs=%d, want untouched result", result.StdoutTruncated, result.StderrTruncated, len(result.Outputs))
	}
}

func TestCommandExecMaxOutputBytesCapsResult(t *testing.T) {
	t.Parallel()

	_, session := newScriptedRunSession(t, cappedOutputFrames()...)
	result, err := session.Command([]string{"noisy"}, RunOptions{MaxOutputBytes: 4}).Exec(t.Context())
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if string(result.Stdout) != "hell" || string(result.Stderr) != "abcd" || !result.StdoutTruncated || !result.StderrTruncated {
		t.Fatalf("result = %q/%q truncated=%v/%v, want 4 bytes of each and truncated", result.Stdout, result.Stderr, result.StdoutTruncated, result.StderrTruncated)
	}
}

func TestNegativeMaxOutputBytesFailsBeforeRunning(t *testing.T) {
	t.Parallel()

	handler, session := newScriptedRunSession(t, cappedOutputFrames()...)
	if _, err := session.Exec(t.Context(), "noisy", WithMaxOutputBytes(-1)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Exec error = %v, want ErrInvalidArgument", err)
	}
	if _, err := session.Command([]string{"noisy"}, RunOptions{MaxOutputBytes: -1}).Exec(t.Context()); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Command.Exec error = %v, want ErrInvalidArgument", err)
	}
	if starts := handler.starts.Load(); starts != 0 {
		t.Fatalf("run starts = %d, want the command never sent", starts)
	}
}
