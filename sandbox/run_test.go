package sandbox

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
	"pgregory.net/rapid"
)

func Test_runTimeoutMs(t *testing.T) {
	for _, tt := range loadParityVectors(t).RunTimeoutMs {
		t.Run(tt.Name, func(t *testing.T) {
			var timeout *time.Duration
			if tt.TimeoutNs != nil {
				d := time.Duration(*tt.TimeoutNs)
				timeout = &d
			}

			got := runTimeoutMs(timeout)

			if got != tt.Want {
				t.Fatalf("runTimeoutMs(%v) = %d, want %d", timeout, got, tt.Want)
			}
		})
	}
}

func Test_runTimeoutMs_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := time.Duration(rapid.Int64().Draw(t, "a"))
		b := time.Duration(rapid.Int64().Draw(t, "b"))
		if a > b {
			a, b = b, a
		}

		gotA, gotB := runTimeoutMs(&a), runTimeoutMs(&b)

		if a <= 0 && gotA != 0 {
			t.Fatalf("non-positive budget %v rendered %d, want unbounded", a, gotA)
		}
		if a > 0 && gotA == 0 {
			t.Fatalf("positive budget %v rendered 0, which the guest reads as unbounded", a)
		}
		if gotA > gotB {
			t.Fatalf("budget %v rendered %d but larger budget %v rendered %d", a, gotA, b, gotB)
		}
		if a >= time.Millisecond && gotA < math.MaxUint32 && time.Duration(gotA)*time.Millisecond > a {
			t.Fatalf("budget %v rendered %dms, longer than asked", a, gotA)
		}
		if gotA < math.MaxUint32 && a-time.Duration(gotA)*time.Millisecond >= time.Millisecond {
			t.Fatalf("budget %v rendered %dms, losing a whole millisecond or more", a, gotA)
		}
	})
}

func Test_outputCap_retain(t *testing.T) {
	for _, tt := range loadParityVectors(t).Output {
		c := outputCap{limit: tt.Limit}
		if got := c.retain([]byte(tt.Text)); string(got) != tt.Text[:tt.Kept] || c.truncated != (tt.Kept < len(tt.Text)) {
			t.Errorf("limit %d: %x truncated %v", tt.Limit, got, c.truncated)
		}
	}
}

func Test_outputCap_retain_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		data := []byte(rapid.String().Draw(t, "text"))
		limit := rapid.IntRange(0, len(data)+1).Draw(t, "limit")
		c := outputCap{limit: limit}
		var got []byte
		for chunk := range slices.Chunk(data, rapid.IntRange(1, 8).Draw(t, "width")) {
			got = append(got, c.retain(chunk)...)
		}
		n := len(data)
		if limit > 0 {
			n = min(n, limit)
		}
		if !bytes.Equal(got, data[:n]) || c.truncated != (n < len(data)) {
			t.Fatalf("retained %x truncated %v", got, c.truncated)
		}
	})
}

func Test_Session_Command_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		argv := rapid.SliceOfN(rapid.String(), 1, 12).Draw(t, "argv")
		want := slices.Clone(argv)
		cmd := new(Session).Command(argv)
		argv[0] += "!"
		if !slices.Equal(cmd.argv, want) {
			t.Fatalf("argv %q, want %q", cmd.argv, want)
		}
	})
}

func Test_runSessionTerminationCause(t *testing.T) {
	for _, tt := range loadParityVectors(t).Reasons {
		if got := runSessionTerminationCause(tt.Reason); got != tt.Cause {
			t.Errorf("%q: got %q", tt.Reason, got)
		}
	}
}

func Test_runSessionTerminationCause_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cause := rapid.StringMatching("[a-z_]{1,32}").Draw(t, "cause")
		if got := runSessionTerminationCause("session_terminated: " + cause + " :" + rapid.String().Draw(t, "detail")); got != cause {
			t.Fatalf("cause %q", got)
		}
	})
}

func Fuzz_runSessionTerminationCause(f *testing.F) {
	f.Add("session_terminated:expired: detail")
	f.Fuzz(func(t *testing.T, reason string) {
		got := runSessionTerminationCause(reason)
		if strings.Contains(got, ":") || got != "" && !strings.HasPrefix(reason, "session_terminated:") {
			t.Fatalf("cause %q", got)
		}
	})
}

func Test_Session_Command(t *testing.T) {
	for _, tt := range []struct {
		name string
		argv []string
	}{
		{"When_arguments_contain_spaces_then_should_preserve_boundaries", []string{"sh", "-c", "echo hello world"}},
		{"When_caller_mutates_argv_then_should_keep_original", []string{"sh", "-c", "echo hi"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			argv := slices.Clone(tt.argv)
			cmd := new(Session).Command(argv)
			argv[0] = "rm"
			if !slices.Equal(cmd.argv, tt.argv) {
				t.Fatalf("argv %q want %q", cmd.argv, tt.argv)
			}
		})
	}
}

func Test_Command_Stream(t *testing.T) {
	cases := []struct {
		name string
		argv []string
	}{
		{"When_argv_is_nil_then_should_reject", nil},
		{"When_argv_is_empty_then_should_reject", []string{}},
		{"When_executable_is_empty_then_should_reject", []string{"", "-c", "echo hi"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session := &Session{client: &Client{}, ID: "session-1"}

			_, err := session.Command(tc.argv).Stream(context.Background())
			if err == nil {
				t.Fatalf("Stream(%q) succeeded, want an error", tc.argv)
			}
			if !strings.Contains(err.Error(), "empty command") {
				t.Fatalf("Stream(%q) error = %v, want it to mention %q", tc.argv, err, "empty command")
			}
		})
	}
}

type frameStream struct {
	frames []*sandboxv1.RunResponse
	next   int
	block  chan struct{}
}

func (s *frameStream) Send(*sandboxv1.RunRequest) error { return nil }

func (s *frameStream) Receive() (*sandboxv1.RunResponse, error) {
	if s.next < len(s.frames) {
		frame := s.frames[s.next]
		s.next++
		return frame, nil
	}
	<-s.block
	return nil, io.EOF
}

func (s *frameStream) CloseRequest() error { return nil }

func stdoutFrame(data string) *sandboxv1.RunResponse {
	return &sandboxv1.RunResponse{Payload: &sandboxv1.RunResponse_Stdout{Stdout: []byte(data)}}
}

func stderrFrame(data string) *sandboxv1.RunResponse {
	return &sandboxv1.RunResponse{Payload: &sandboxv1.RunResponse_Stderr{Stderr: []byte(data)}}
}

func exitFrame(exit *sandboxv1.RunExit) *sandboxv1.RunResponse {
	return &sandboxv1.RunResponse{Payload: &sandboxv1.RunResponse_Exit{Exit: exit}}
}

func resultFromFrames(t *testing.T, frames ...*sandboxv1.RunResponse) *Result {
	t.Helper()
	h := newFrameHandle(t, frames...)
	result, err := h.Wait()
	if err != nil {
		t.Fatalf("Wait() error = %v, want nil", err)
	}
	return result
}

func newFrameHandle(t *testing.T, frames ...*sandboxv1.RunResponse) *RunHandle {
	t.Helper()
	stream := &frameStream{frames: frames, block: make(chan struct{})}
	t.Cleanup(func() { close(stream.block) })
	h := &RunHandle{
		stream: stream,
		waitCh: make(chan *Result, 1),
		errCh:  make(chan error, 1),
	}
	stdoutR, stdoutW := io.Pipe()
	stderrR, stderrW := io.Pipe()
	go func() { _, _ = io.Copy(io.Discard, stdoutR) }()
	go func() { _, _ = io.Copy(io.Discard, stderrR) }()
	go h.pumpResponses(stdoutW, stderrW, false, 0)
	return h
}

func Test_RunHandle_pumpResponses(t *testing.T) {
	for _, tt := range []struct {
		name string
		exit *sandboxv1.RunExit
		want Result
	}{
		{"When_timeout_exits_zero_then_should_report_timeout", &sandboxv1.RunExit{TimedOut: true, Reason: "timeout"}, Result{Status: CommandStatusTimedOut, Reason: "timeout"}},
		{"When_grace_expires_then_should_keep_reason", &sandboxv1.RunExit{ExitCode: -1, TimedOut: true, Reason: "grace_timeout"}, Result{ExitCode: -1, Status: CommandStatusTimedOut, Reason: "grace_timeout"}},
		{"When_exit_is_clean_then_should_succeed", &sandboxv1.RunExit{Reason: "exit"}, Result{Status: CommandStatusSucceeded, Reason: "exit"}},
		{"When_exit_is_nonzero_then_should_fail", &sandboxv1.RunExit{ExitCode: 2, Reason: "exit"}, Result{ExitCode: 2, Status: CommandStatusFailed, Reason: "exit"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := resultFromFrames(t, exitFrame(tt.exit))
			if !reflect.DeepEqual(*got, tt.want) {
				t.Fatalf("got %+v want %+v", *got, tt.want)
			}
		})
	}
}

func Test_RunHandle_pumpResponses_timeout_preserves_output(t *testing.T) {
	result := resultFromFrames(t,
		stdoutFrame("listening on :3000\n"),
		stderrFrame("warn: slow start\n"),
		exitFrame(&sandboxv1.RunExit{ExitCode: 0, TimedOut: true, Reason: "timeout"}),
	)

	if result.Status != CommandStatusTimedOut {
		t.Fatalf("Status = %s, want %s", result.Status, CommandStatusTimedOut)
	}
	if got := result.StdoutString(); got != "listening on :3000" {
		t.Errorf("Stdout = %q, want the output captured before the budget expired", got)
	}
	if got := result.StderrString(); got != "warn: slow start" {
		t.Errorf("Stderr = %q, want the output captured before the budget expired", got)
	}
}

func Test_RunHandle_Wait_repeated_calls_return_cached_result(t *testing.T) {
	h := newFrameHandle(t, exitFrame(&sandboxv1.RunExit{ExitCode: 0, Reason: "exit"}))

	first, firstErr := h.Wait()
	if firstErr != nil {
		t.Fatalf("first Wait() error = %v, want nil", firstErr)
	}

	done := make(chan struct{})
	var second *Result
	var secondErr error
	go func() {
		defer close(done)
		second, secondErr = h.Wait()
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("second Wait blocked; the terminal outcome must be cached")
	}

	if secondErr != nil {
		t.Errorf("second Wait() error = %v, want nil", secondErr)
	}
	if first != second {
		t.Error("repeated Wait calls must return the same cached result")
	}
}

func Test_RunHandle_Wait_returns_stream_error(t *testing.T) {
	h := newFrameHandle(t)
	sentinel := errors.New("stream reset")
	h.errCh <- sentinel

	result, err := h.Wait()

	if !errors.Is(err, sentinel) {
		t.Fatalf("Wait() error = %v, want the underlying stream error", err)
	}
	if result != nil {
		t.Errorf("result = %+v, want nil alongside a stream error", result)
	}
}

func Test_RunHandle_pumpResponses_ignores_keepalives(t *testing.T) {
	keepalive := &sandboxv1.RunResponse{Payload: &sandboxv1.RunResponse_Keepalive{Keepalive: true}}
	result := resultFromFrames(t,
		keepalive,
		stdoutFrame("out\n"),
		keepalive,
		stderrFrame("err\n"),
		keepalive,
		exitFrame(&sandboxv1.RunExit{ExitCode: 0, Reason: "exit"}),
	)

	if result.Status != CommandStatusSucceeded {
		t.Errorf("Status = %s, want %s", result.Status, CommandStatusSucceeded)
	}
	if string(result.Stdout) != "out\n" || string(result.Stderr) != "err\n" {
		t.Errorf("output = %q/%q, want out/err only", result.Stdout, result.Stderr)
	}
}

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
	session := newStreamTestSession(newControlTestClient(t, &controlHandler{}), server.URL)
	t.Cleanup(session.Release)
	return handler, session
}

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
