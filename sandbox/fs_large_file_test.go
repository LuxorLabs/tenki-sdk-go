package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

// largeFileDataPlane enforces the data plane's unary limit and keeps one file served over both RPC shapes.
type largeFileDataPlane struct {
	sandboxv1connect.UnimplementedSandboxSessionDataPlaneServiceHandler
	mu            sync.Mutex
	content       []byte
	unaryWrites   int
	streamWrites  int
	maxFrameBytes int
	streamReads   int
	// fileMode is the existing file's stat mode; zero means the file does not exist.
	fileMode        uint32
	streamStartMode uint32
}

func (d *largeFileDataPlane) Stat(context.Context,
	*connect.Request[sandboxv1.SandboxSessionDataPlaneServiceStatRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceStatResponse], error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceStatResponse{
		Response: &sandboxv1.StatResponse{Exists: d.fileMode != 0, Mode: d.fileMode, Size: int64(len(d.content))},
	}), nil
}

func (d *largeFileDataPlane) WriteFile(_ context.Context,
	req *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceWriteFileRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceWriteFileResponse], error) {
	content := req.Msg.GetRequest().GetContent()
	if len(content) > maxUnaryFileBytes {
		return nil, connect.NewError(connect.CodeResourceExhausted, fmt.Errorf(
			"file too large for WriteFile: size_bytes=%d max_bytes=%d; use WriteFileStream", len(content), maxUnaryFileBytes))
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.unaryWrites++
	d.content = append([]byte(nil), content...)
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileResponse{
		Response: &sandboxv1.WriteFileResponse{SizeBytes: int64(len(content))},
	}), nil
}

func (d *largeFileDataPlane) WriteFileStream(_ context.Context,
	stream *connect.ClientStream[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse], error) {
	var content []byte
	maxFrame := 0
	startMode := uint32(0)
	for stream.Receive() {
		if start := stream.Msg().GetFrame().GetStart(); start != nil {
			startMode = start.GetMode()
		}
		data := stream.Msg().GetFrame().GetData()
		maxFrame = max(maxFrame, len(data))
		content = append(content, data...)
	}
	if err := stream.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.streamWrites++
	d.maxFrameBytes = maxFrame
	d.streamStartMode = startMode
	d.content = content
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse{
		Response: &sandboxv1.WriteFileStreamResponse{BytesWritten: int64(len(content))},
	}), nil
}

func (d *largeFileDataPlane) ReadFile(context.Context,
	*connect.Request[sandboxv1.SandboxSessionDataPlaneServiceReadFileRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceReadFileResponse], error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.content) > maxUnaryFileBytes {
		return nil, connect.NewError(connect.CodeResourceExhausted, fmt.Errorf(
			"file too large for ReadFile: size_bytes=%d max_bytes=%d; use ReadFileStream", len(d.content), maxUnaryFileBytes))
	}
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceReadFileResponse{
		Response: &sandboxv1.ReadFileResponse{Content: d.content},
	}), nil
}

func (d *largeFileDataPlane) ReadFileStream(_ context.Context,
	_ *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamRequest],
	stream *connect.ServerStream[sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamResponse],
) error {
	d.mu.Lock()
	d.streamReads++
	content := d.content
	d.mu.Unlock()
	for off := 0; off < len(content); off += 1 << 20 {
		if err := stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamResponse{Response: &sandboxv1.ReadFileStreamResponse{
			Data: content[off:min(len(content), off+1<<20)],
		}}); err != nil {
			return err
		}
	}
	return stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamResponse{Response: &sandboxv1.ReadFileStreamResponse{Eof: true}})
}

func newLargeFileSession(t *testing.T, dp *largeFileDataPlane) *Session {
	t.Helper()
	mux := http.NewServeMux()
	path, service := sandboxv1connect.NewSandboxSessionDataPlaneServiceHandler(dp)
	mux.Handle(path, service)
	server := httptest.NewServer(h2c.NewHandler(mux, &http2.Server{}))
	t.Cleanup(server.Close)
	return newStreamTestSession(newStreamTestClient(t, &streamTestHandler{}), server.URL)
}

func TestFilesAboveTheUnaryLimitRoundTripOverStreams(t *testing.T) {
	dp := &largeFileDataPlane{}
	session := newLargeFileSession(t, dp)
	data := bytes.Repeat([]byte("0123456789abcdef"), (maxUnaryFileBytes+3<<20)/16)

	if err := session.WriteFile(t.Context(), "/home/tenki/big", data); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if dp.unaryWrites != 0 || dp.streamWrites != 1 {
		t.Fatalf("unary writes = %d, stream writes = %d; want the stream RPC only", dp.unaryWrites, dp.streamWrites)
	}
	if dp.maxFrameBytes > writeStreamFrameBytes {
		t.Fatalf("largest frame = %d bytes, want at most %d", dp.maxFrameBytes, writeStreamFrameBytes)
	}

	got, err := session.ReadFile(t.Context(), "/home/tenki/big")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if dp.streamReads != 1 {
		t.Fatalf("stream reads = %d, want 1", dp.streamReads)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("read %d bytes that differ from the %d written", len(got), len(data))
	}
}

func TestLargeWriteKeepsAnExistingFilesMode(t *testing.T) {
	data := bytes.Repeat([]byte("x"), maxUnaryFileBytes+1)
	for _, tc := range []struct {
		name     string
		fileMode uint32
		want     uint32
	}{
		{name: "new file", fileMode: 0, want: 0o644},
		{name: "existing 0600 file", fileMode: 0o600, want: 0o600},
		{name: "existing setuid file", fileMode: uint32(os.ModeSetuid) | 0o750, want: 0o750},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dp := &largeFileDataPlane{fileMode: tc.fileMode}
			session := newLargeFileSession(t, dp)
			if err := session.WriteFile(t.Context(), "/home/tenki/big", data); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if dp.streamStartMode != tc.want {
				t.Fatalf("stream start mode = %o, want %o", dp.streamStartMode, tc.want)
			}
		})
	}
}

func TestFilesWithinTheUnaryLimitStayUnary(t *testing.T) {
	dp := &largeFileDataPlane{}
	session := newLargeFileSession(t, dp)
	data := bytes.Repeat([]byte("x"), maxUnaryFileBytes)

	if err := session.WriteFile(t.Context(), "/home/tenki/small", data); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	got, err := session.ReadFile(t.Context(), "/home/tenki/small")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if dp.unaryWrites != 1 || dp.streamWrites != 0 || dp.streamReads != 0 {
		t.Fatalf("unary writes = %d, stream writes = %d, stream reads = %d; want unary only",
			dp.unaryWrites, dp.streamWrites, dp.streamReads)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("read content differs from the written content")
	}
}

func TestReadFileKeepsOtherUnaryErrors(t *testing.T) {
	session := newWriteFaultSession(t, &writeFaultHandler{})
	_, err := session.ReadFile(t.Context(), "/home/tenki/missing")
	if err == nil || errors.Is(err, ErrFileTooLarge) {
		t.Fatalf("err = %v, want the unary error without a stream fallback", err)
	}
}
