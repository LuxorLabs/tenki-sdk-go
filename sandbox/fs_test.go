package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
	"pgregory.net/rapid"
)

func Test_parallelRange(t *testing.T) {
	for _, tt := range []struct {
		size        int64
		lanes, lane int
		start, end  int64
	}{{0, 1, 0, 0, 0}, {7, 3, 0, 0, 3}, {7, 3, 2, 6, 7}, {2, 4, 3, 2, 2}} {
		if start, end := parallelRange(tt.size, tt.lanes, tt.lane); start != tt.start || end != tt.end {
			t.Errorf("%+v: %d..%d", tt, start, end)
		}
	}
}

func Test_parallelRange_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		size := rapid.Int64Range(1, 1<<30).Draw(t, "size")
		lanes := rapid.IntRange(1, 8).Draw(t, "lanes")
		var next int64
		for lane := range lanes {
			start, end := parallelRange(size, lanes, lane)
			if start != next || end < start || end > size || start < size && end == start {
				t.Fatalf("range %d..%d after %d", start, end, next)
			}
			next = end
		}
		if next != size {
			t.Fatalf("covered %d of %d", next, size)
		}
	})
}

func TestFileInfoFromStatResponse(t *testing.T) {
	t.Parallel()

	t.Run("missing file surfaces ErrFileNotFound", func(t *testing.T) {
		t.Parallel()
		info, err := fileInfoFromStatResponse("/home/tenki/missing", &sandboxv1.StatResponse{Exists: false})
		if info != nil {
			t.Fatalf("expected nil FileInfo, got %+v", info)
		}
		if !errors.Is(err, ErrFileNotFound) {
			t.Fatalf("expected ErrFileNotFound, got %v", err)
		}
	})

	t.Run("existing file maps fields", func(t *testing.T) {
		t.Parallel()
		info, err := fileInfoFromStatResponse("/home/tenki/a.txt", &sandboxv1.StatResponse{
			Exists:         true,
			Size:           5,
			Mode:           0o644,
			IsDir:          false,
			ModifiedUnixNs: 42,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.Path != "/home/tenki/a.txt" || info.Size != 5 || info.Mode != 0o644 || info.ModifiedUnixNs != 42 {
			t.Fatalf("unexpected FileInfo: %+v", info)
		}
	})

	t.Run("nil response surfaces ErrFileNotFound", func(t *testing.T) {
		t.Parallel()
		_, err := fileInfoFromStatResponse("/x", nil)
		if !errors.Is(err, ErrFileNotFound) {
			t.Fatalf("expected ErrFileNotFound, got %v", err)
		}
	})
}

type writeFaultHandler struct {
	sandboxv1connect.UnimplementedSandboxSessionDataPlaneServiceHandler
	delta     int64
	rejectErr *connect.Error
}

func (h *writeFaultHandler) WriteFileStream(_ context.Context,
	stream *connect.ClientStream[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse], error) {
	var received int64
	for stream.Receive() {
		received += int64(len(stream.Msg().GetFrame().GetData()))
		if h.rejectErr != nil && received > 0 {
			return nil, h.rejectErr
		}
	}
	if err := stream.Err(); err != nil {
		return nil, err
	}
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse{
		Response: &sandboxv1.WriteFileStreamResponse{BytesWritten: received + h.delta},
	}), nil
}

func (h *writeFaultHandler) WriteFile(_ context.Context,
	req *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceWriteFileRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceWriteFileResponse], error) {
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileResponse{
		Response: &sandboxv1.WriteFileResponse{SizeBytes: int64(len(req.Msg.GetRequest().GetContent())) + h.delta},
	}), nil
}

func TestWritesFailWhenTheSandboxSavesADifferentByteCount(t *testing.T) {
	data := bytes.Repeat([]byte("x"), 64<<10)
	writes := map[string]func(context.Context, *Session) error{
		"WriteFile": func(ctx context.Context, s *Session) error {
			return s.WriteFile(ctx, "/home/tenki/out", data)
		},
		"WriteFileStream": func(ctx context.Context, s *Session) error {
			return s.WriteFileStream(ctx, "/home/tenki/out", bytes.NewReader(data))
		},
		"WriteStream": func(ctx context.Context, s *Session) error {
			w, err := s.WriteStream(ctx, "/home/tenki/out")
			if err != nil {
				return err
			}
			if _, err := w.Write(data); err != nil {
				return err
			}
			return w.Close()
		},
	}
	for name, write := range writes {
		for _, delta := range []int64{0, -1, 1, -int64(len(data))} {
			session := newFileTestSession(t, &writeFaultHandler{delta: delta})
			err := write(t.Context(), session)
			if delta == 0 {
				if err != nil {
					t.Fatalf("%s full write: %v", name, err)
				}
				continue
			}
			if !errors.Is(err, ErrIncompleteWrite) {
				t.Fatalf("%s delta %d: err = %v, want ErrIncompleteWrite", name, delta, err)
			}
		}
	}
}

func TestWriteFileStreamReturnsTheServerRejection(t *testing.T) {
	session := newFileTestSession(t, &writeFaultHandler{
		rejectErr: connect.NewError(connect.CodeResourceExhausted, errors.New("no space left on device")),
	})

	err := session.WriteFileStream(t.Context(), "/home/tenki/out", io.LimitReader(zeroReader{}, 256<<20))
	if err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("err = %v, want the server rejection instead of EOF", err)
	}
	if connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("code = %v, want resource_exhausted (err = %v)", connect.CodeOf(err), err)
	}
}

func TestDataLossMapsToErrIncompleteWriteOnlyForWrites(t *testing.T) {
	dataLoss := connect.NewError(connect.CodeDataLoss, errors.New("incomplete write: sandbox wrote 2 of 4 bytes"))
	if err := mapWriteError(dataLoss); !errors.Is(err, ErrIncompleteWrite) {
		t.Fatalf("mapWriteError = %v, want ErrIncompleteWrite", err)
	}
	if err := mapError(dataLoss); errors.Is(err, ErrIncompleteWrite) {
		t.Fatalf("mapError = %v, want DATA_LOSS outside writes left unclassified", err)
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

type rejectingWriteDataPlane struct {
	sandboxv1connect.UnimplementedSandboxSessionDataPlaneServiceHandler
}

func (rejectingWriteDataPlane) WriteFileStream(
	context.Context,
	*connect.ClientStream[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse], error) {
	return nil, connect.NewError(connect.CodeUnavailable, errors.New("upstream unavailable"))
}

type acceptingEarlyWriteDataPlane struct {
	sandboxv1connect.UnimplementedSandboxSessionDataPlaneServiceHandler
}

func (acceptingEarlyWriteDataPlane) WriteFileStream(
	context.Context,
	*connect.ClientStream[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse], error) {
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse{}), nil
}

type consumingWriteDataPlane struct {
	sandboxv1connect.UnimplementedSandboxSessionDataPlaneServiceHandler
	received chan []byte
}

func (d consumingWriteDataPlane) WriteFileStream(
	_ context.Context,
	stream *connect.ClientStream[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse], error) {
	var data []byte
	for stream.Receive() {
		data = append(data, stream.Msg().GetFrame().GetData()...)
	}
	if err := stream.Err(); err != nil {
		return nil, err
	}
	d.received <- data
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse{
		Response: &sandboxv1.WriteFileStreamResponse{BytesWritten: int64(len(data))},
	}), nil
}

func newTestFileStreamWriter(t *testing.T, handler sandboxv1connect.SandboxSessionDataPlaneServiceHandler) *fileStreamWriter {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(sandboxv1connect.NewSandboxSessionDataPlaneServiceHandler(handler))
	server := h2cTestServer(mux)
	t.Cleanup(server.Close)
	httpClient := &http.Client{Transport: newHTTP2Transport(server.URL)}
	stream := sandboxv1connect.NewSandboxSessionDataPlaneServiceClient(httpClient, server.URL).WriteFileStream(context.Background())
	return &fileStreamWriter{stream: stream}
}

func writeUntilError(writer *fileStreamWriter) error {
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if _, err := writer.Write([]byte("chunk")); err != nil {
			return err
		}
	}
	return nil
}

func TestFileStreamWriterFailsWhenServerEndsStreamEarly(t *testing.T) {
	writer := newTestFileStreamWriter(t, acceptingEarlyWriteDataPlane{})
	err := writeUntilError(writer)
	if err == nil {
		t.Fatal("writes kept succeeding after the server ended the stream")
	}
	if errors.Is(err, io.EOF) || !errors.Is(err, ErrStreamClosed) || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("err=%v, want ErrStreamClosed and io.ErrClosedPipe for data the server never received", err)
	}
}

func TestFileStreamWriterReturnsServerErrorAfterEarlyReject(t *testing.T) {
	writer := newTestFileStreamWriter(t, rejectingWriteDataPlane{})
	err := writeUntilError(writer)
	if err == nil {
		t.Fatal("writes kept succeeding after the server rejected the stream")
	}
	if code := connect.CodeOf(err); code != connect.CodeUnavailable {
		t.Fatalf("code=%v err=%v, want the server's unavailable error instead of a bare EOF", code, err)
	}
	if closeErr := writer.Close(); connect.CodeOf(closeErr) != connect.CodeUnavailable {
		t.Fatalf("close after a failed write: %v, want the same server error", closeErr)
	}
}

func TestFileStreamWriterSucceedsWhenServerConsumesAllData(t *testing.T) {
	handler := consumingWriteDataPlane{received: make(chan []byte, 1)}
	writer := newTestFileStreamWriter(t, handler)
	for _, chunk := range []string{"foo", "bar", "baz"} {
		if _, err := writer.Write([]byte(chunk)); err != nil {
			t.Fatalf("write %q: %v", chunk, err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := string(<-handler.received); got != "foobarbaz" {
		t.Fatalf("server received %q, want %q", got, "foobarbaz")
	}
}

type largeFileDataPlane struct {
	sandboxv1connect.UnimplementedSandboxSessionDataPlaneServiceHandler
	mu            sync.Mutex
	content       []byte
	unaryWrites   int
	streamWrites  int
	maxFrameBytes int
	streamReads   int
	rangeReads    int

	reportedSizeDelta int64

	ignoreUploads  bool
	refuseParallel bool

	legacyStat bool

	failWholeFileStreams bool

	failParts bool
	onPart    func()

	neverCommit     bool
	commitEveryPart bool

	statDir        bool
	statErr        error
	parallelParts  int
	upload         []byte
	uploadReceived int64

	failRanges bool

	failStreams bool

	onRangeRead func()

	tooLargeSize *int64

	fileMode        uint32
	streamStartMode uint32

	startModes []uint32

	replacedDuringRead bool
	stats              int64
}

func (d *largeFileDataPlane) Stat(context.Context,
	*connect.Request[sandboxv1.SandboxSessionDataPlaneServiceStatRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceStatResponse], error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stats++
	if d.statErr != nil {
		return nil, d.statErr
	}
	modified := int64(1)
	if d.replacedDuringRead {
		modified = d.stats
	}
	mode := d.fileMode
	if mode == 0 && d.content != nil {
		mode = 0o644
	}
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceStatResponse{
		Response: &sandboxv1.StatResponse{
			Exists: mode != 0 || d.statDir, IsDir: d.statDir, Mode: mode, Size: int64(len(d.content)), ModifiedUnixNs: modified,
			SupportsParallelFileWrites: !d.legacyStat,
		},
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
	var start *sandboxv1.WriteFileStreamStart
	var content []byte
	maxFrame := 0
	startMode := uint32(0)
	for stream.Receive() {
		frame := stream.Msg().GetFrame()
		if s := frame.GetStart(); s != nil {
			start = s
			startMode = s.GetMode()
			continue
		}
		maxFrame = max(maxFrame, len(frame.GetData()))
		content = append(content, frame.GetData()...)
	}
	if err := stream.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.maxFrameBytes = max(d.maxFrameBytes, maxFrame)
	d.streamStartMode = startMode
	d.startModes = append(d.startModes, startMode)
	resp := &sandboxv1.WriteFileStreamResponse{BytesWritten: int64(len(content))}
	if start.GetUploadId() != "" && !d.ignoreUploads {
		if d.onPart != nil {
			d.onPart()
		}
		if d.failParts {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("connection reset by peer"))
		}
		if d.refuseParallel {
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(
				"this sandbox's guest agent does not support parallel file writes; create the sandbox again from a current image"))
		}
		d.parallelParts++
		if d.upload == nil {
			d.upload = make([]byte, start.GetTotalSize())
		}
		copy(d.upload[start.GetOffset():], content)
		d.uploadReceived += int64(len(content))
		resp.UploadId = start.GetUploadId()
		if d.neverCommit || d.commitEveryPart {
			resp.Committed = d.commitEveryPart
		} else if d.uploadReceived == start.GetTotalSize() {
			d.content, d.upload, d.uploadReceived = d.upload, nil, 0
			resp.Committed = true
		}
		return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse{Response: resp}), nil
	}
	if d.failWholeFileStreams && start.GetUploadId() == "" {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("connection reset by peer"))
	}
	d.streamWrites++
	d.content = content
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse{Response: resp}), nil
}

func (d *largeFileDataPlane) ReadFile(context.Context,
	*connect.Request[sandboxv1.SandboxSessionDataPlaneServiceReadFileRequest],
) (*connect.Response[sandboxv1.SandboxSessionDataPlaneServiceReadFileResponse], error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.content) > maxUnaryFileBytes {
		size := int64(len(d.content))
		if d.tooLargeSize != nil {
			size = *d.tooLargeSize
		}
		return nil, connect.NewError(connect.CodeResourceExhausted, fmt.Errorf(
			"file too large for ReadFile: size_bytes=%d max_bytes=%d; use ReadFileStream", size, maxUnaryFileBytes))
	}
	return connect.NewResponse(&sandboxv1.SandboxSessionDataPlaneServiceReadFileResponse{
		Response: &sandboxv1.ReadFileResponse{Content: d.content},
	}), nil
}

func (d *largeFileDataPlane) ReadFileStream(_ context.Context,
	req *connect.Request[sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamRequest],
	stream *connect.ServerStream[sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamResponse],
) error {
	d.mu.Lock()
	d.streamReads++
	ranged := req.Msg.GetRequest().GetLength() > 0
	if ranged {
		d.rangeReads++
	}
	content := d.content
	reported := int64(len(content))
	if ranged {
		reported += d.reportedSizeDelta
	}
	d.mu.Unlock()
	offset := req.Msg.GetRequest().GetOffset()
	if ranged && d.onRangeRead != nil {
		d.onRangeRead()
	}
	if d.failStreams {
		return connect.NewError(connect.CodePermissionDenied, errors.New("permission denied"))
	}
	if ranged && offset > 0 && d.failRanges {
		return connect.NewError(connect.CodeUnavailable, errors.New("connection reset by peer"))
	}
	end := int64(len(content))
	if ranged {
		end = min(end, offset+req.Msg.GetRequest().GetLength())
	}
	for at := offset; at < end; at += 1 << 20 {
		if err := stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamResponse{Response: &sandboxv1.ReadFileStreamResponse{
			Data:      content[at:min(end, at+1<<20)],
			TotalSize: reported,
		}}); err != nil {
			return err
		}
	}
	return stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamResponse{
		Response: &sandboxv1.ReadFileStreamResponse{Eof: true, TotalSize: reported},
	})
}

func TestFilesAboveTheUnaryLimitRoundTripOverStreams(t *testing.T) {
	dp := &largeFileDataPlane{}
	session := newFileTestSession(t, dp)
	data := bytes.Repeat([]byte("0123456789abcdef"), (maxUnaryFileBytes+3<<20)/16)

	if err := session.WriteFile(t.Context(), "/home/tenki/big", data); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if dp.unaryWrites != 0 || dp.streamWrites != 0 || dp.parallelParts != 5 {
		t.Fatalf("unary writes = %d, whole-file streams = %d, parallel parts = %d; want 5 parallel parts",
			dp.unaryWrites, dp.streamWrites, dp.parallelParts)
	}
	if dp.maxFrameBytes > writeStreamFrameBytes {
		t.Fatalf("largest frame = %d bytes, want at most %d", dp.maxFrameBytes, writeStreamFrameBytes)
	}

	got, err := session.ReadFile(t.Context(), "/home/tenki/big")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	if dp.rangeReads != 5 || dp.streamReads != 5 {
		t.Fatalf("range reads = %d, stream reads = %d; want 5 ranged reads", dp.rangeReads, dp.streamReads)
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
			session := newFileTestSession(t, dp)
			if err := session.WriteFile(t.Context(), "/home/tenki/big", data); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if dp.streamStartMode != tc.want {
				t.Fatalf("stream start mode = %o, want %o", dp.streamStartMode, tc.want)
			}
		})
	}
}

func TestParallelWriteKeepsAnExistingFilesMode(t *testing.T) {
	data := bytes.Repeat([]byte("x"), maxUnaryFileBytes+1)
	for _, path := range []struct {
		name   string
		refuse bool
	}{{"parallel parts", false}, {"single-stream fallback", true}} {
		for _, tc := range []struct {
			name     string
			fileMode uint32
			want     uint32
		}{
			{name: "new file", fileMode: 0, want: 0o644},
			{name: "existing 0600 file", fileMode: 0o600, want: 0o600},
			{name: "existing setuid file", fileMode: uint32(os.ModeSetuid) | 0o750, want: 0o750},
		} {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				dp := &largeFileDataPlane{fileMode: tc.fileMode, refuseParallel: path.refuse}
				session := newFileTestSession(t, dp)
				if err := session.WriteFile(t.Context(), "/home/tenki/big", data); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				if !path.refuse && dp.parallelParts < 2 {
					t.Fatalf("parallel parts = %d, want the write split across lanes", dp.parallelParts)
				}
				for i, mode := range dp.startModes {
					if mode != tc.want {
						t.Fatalf("stream %d start mode = %o, want %o (all modes %o)", i, mode, tc.want, dp.startModes)
					}
				}
			})
		}
	}
}

func TestFilesWithinTheUnaryLimitStayUnary(t *testing.T) {
	dp := &largeFileDataPlane{}
	session := newFileTestSession(t, dp)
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
	session := newFileTestSession(t, &writeFaultHandler{})
	_, err := session.ReadFile(t.Context(), "/home/tenki/missing")
	if err == nil || errors.Is(err, ErrFileTooLarge) {
		t.Fatalf("err = %v, want the unary error without a stream fallback", err)
	}
}

func TestReadFileFallsBackToOneStreamWhenTheFileSizeChanges(t *testing.T) {
	dp := &largeFileDataPlane{reportedSizeDelta: 1}
	session := newFileTestSession(t, dp)
	data := bytes.Repeat([]byte("0123456789abcdef"), (maxUnaryFileBytes+3<<20)/16)
	if err := session.WriteFile(t.Context(), "/home/tenki/big", data); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	got, err := session.ReadFile(t.Context(), "/home/tenki/big")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("read %d bytes that differ from the %d written", len(got), len(data))
	}
	if dp.streamReads != dp.rangeReads+1 {
		t.Fatalf("stream reads = %d, range reads = %d; want one whole-file stream after the ranged attempt", dp.streamReads, dp.rangeReads)
	}
}

func TestReadFileFallsBackToOneStreamWhenARangeFails(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcdef"), (maxUnaryFileBytes+3<<20)/16)
	dp := &largeFileDataPlane{content: data, failRanges: true}
	session := newFileTestSession(t, dp)

	got, err := session.ReadFile(t.Context(), "/home/tenki/big")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("read %d bytes that differ from the %d written", len(got), len(data))
	}
	if dp.rangeReads == 0 || dp.streamReads != dp.rangeReads+1 {
		t.Fatalf("stream reads = %d, range reads = %d; want one whole-file stream after the ranged attempt", dp.streamReads, dp.rangeReads)
	}
}

func TestReadFileFallsBackToOneStreamWhenTheFileIsReplacedDuringTheRead(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcdef"), (maxUnaryFileBytes+3<<20)/16)
	dp := &largeFileDataPlane{content: data, replacedDuringRead: true}
	session := newFileTestSession(t, dp)

	got, err := session.ReadFile(t.Context(), "/home/tenki/big")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("read %d bytes that differ from the %d written", len(got), len(data))
	}
	if dp.rangeReads == 0 || dp.streamReads != dp.rangeReads+1 {
		t.Fatalf("stream reads = %d, range reads = %d; want one whole-file stream after the ranged attempt", dp.streamReads, dp.rangeReads)
	}
}

func TestReadFileReturnsTheStreamErrorWhenTheFallbackAlsoFails(t *testing.T) {
	data := bytes.Repeat([]byte("x"), maxUnaryFileBytes+1)
	dp := &largeFileDataPlane{content: data, failStreams: true}
	session := newFileTestSession(t, dp)

	_, err := session.ReadFile(t.Context(), "/home/tenki/big")
	if err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("err = %v, want the whole-file stream's permission error", err)
	}
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if dp.rangeReads == 0 || dp.streamReads != dp.rangeReads+1 {
		t.Fatalf("stream reads = %d, range reads = %d; want the ranged attempt then one whole-file stream", dp.streamReads, dp.rangeReads)
	}
}

func TestReadFileReturnsTheCallersCancellationDuringAParallelRead(t *testing.T) {
	data := bytes.Repeat([]byte("x"), maxUnaryFileBytes+1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dp := &largeFileDataPlane{content: data, onRangeRead: cancel}
	session := newFileTestSession(t, dp)

	_, err := session.ReadFile(ctx, "/home/tenki/big")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the caller's cancellation", err)
	}
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if dp.rangeReads == 0 || dp.streamReads != dp.rangeReads {
		t.Fatalf("stream reads = %d, range reads = %d; want no whole-file fallback after cancellation", dp.streamReads, dp.rangeReads)
	}
}

func TestDataPlaneLanesUseTheirOwnPooledClients(t *testing.T) {
	client := &Client{}
	shared, releaseShared, err := client.acquireDataPlaneHTTPClient("https://node.test/a", 0)
	if err != nil {
		t.Fatal(err)
	}
	lane, releaseLane, err := client.acquireDataPlaneHTTPClient("https://node.test/b", 1)
	if err != nil {
		t.Fatal(err)
	}
	sameLane, releaseSameLane, err := client.acquireDataPlaneHTTPClient("https://node.test/c", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer releaseShared()
	defer releaseLane()
	defer releaseSameLane()
	if shared == lane {
		t.Fatal("lane 1 reuses the shared connection pool")
	}
	if lane != sameLane {
		t.Fatal("two sessions on lane 1 of one host got different pools")
	}
}

func Test_Session_largeWriteTarget(t *testing.T) {
	for _, tc := range []struct {
		name         string
		dp           *largeFileDataPlane
		wantMode     uint32
		wantParallel bool
		wantErr      string
	}{
		{
			name:    "When_the_stat_fails_then_should_return_error",
			dp:      &largeFileDataPlane{statErr: connect.NewError(connect.CodeUnavailable, errors.New("connection reset by peer"))},
			wantErr: "connection reset by peer",
		},
		{
			name:         "When_the_file_is_missing_then_should_use_0644_and_the_advertised_support",
			dp:           &largeFileDataPlane{},
			wantMode:     0o644,
			wantParallel: true,
		},
		{
			name:         "When_the_path_is_a_directory_then_should_use_0644",
			dp:           &largeFileDataPlane{statDir: true},
			wantMode:     0o644,
			wantParallel: true,
		},
		{
			name:         "When_the_file_exists_then_should_keep_its_permission_bits",
			dp:           &largeFileDataPlane{fileMode: uint32(os.ModeSetuid) | 0o750},
			wantMode:     0o750,
			wantParallel: true,
		},
		{
			name:         "When_the_server_predates_parallel_writes_then_should_report_no_support",
			dp:           &largeFileDataPlane{fileMode: 0o600, legacyStat: true},
			wantMode:     0o600,
			wantParallel: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mode, parallel, err := newFileTestSession(t, tc.dp).largeWriteTarget(t.Context(), "/home/tenki/big", "")
			if gotErr := fmt.Sprint(err); (tc.wantErr == "") != (err == nil) || !strings.Contains(gotErr, tc.wantErr) {
				t.Fatalf("largeWriteTarget error = %v, want %q", err, tc.wantErr)
			}
			if mode != tc.wantMode || parallel != tc.wantParallel {
				t.Fatalf("largeWriteTarget = (%o, %t), want (%o, %t)", mode, parallel, tc.wantMode, tc.wantParallel)
			}
		})
	}
}

func Test_Session_WriteFile(t *testing.T) {
	previous := []byte("previous content")
	data := bytes.Repeat([]byte("0123456789abcdef"), (maxUnaryFileBytes+3<<20)/16)
	for _, tc := range []struct {
		name            string
		dp              *largeFileDataPlane
		wantErr         string
		wantContent     []byte
		wantParts       int
		wantWholeWrites int
		cancelOnPart    bool
	}{
		{
			name:            "When_the_server_advertises_parallel_writes_then_should_write_the_file_as_parts",
			dp:              &largeFileDataPlane{content: previous},
			wantContent:     data,
			wantParts:       5,
			wantWholeWrites: 0,
		},
		{
			name:            "When_the_server_predates_parallel_writes_then_should_write_one_stream_without_sending_parts",
			dp:              &largeFileDataPlane{content: previous, legacyStat: true, ignoreUploads: true},
			wantContent:     data,
			wantParts:       0,
			wantWholeWrites: 1,
		},
		{
			name:            "When_the_single_stream_fails_on_a_server_that_predates_parallel_writes_then_should_keep_the_previous_content",
			dp:              &largeFileDataPlane{content: previous, legacyStat: true, ignoreUploads: true, failWholeFileStreams: true},
			wantErr:         "connection reset by peer",
			wantContent:     previous,
			wantParts:       0,
			wantWholeWrites: 0,
		},
		{
			name:            "When_the_guest_refuses_parts_then_should_rewrite_the_whole_file_in_one_stream",
			dp:              &largeFileDataPlane{content: previous, refuseParallel: true},
			wantContent:     data,
			wantParts:       0,
			wantWholeWrites: 1,
		},
		{
			name:            "When_a_part_fails_then_should_rewrite_the_whole_file_in_one_stream",
			dp:              &largeFileDataPlane{content: previous, failParts: true},
			wantContent:     data,
			wantParts:       0,
			wantWholeWrites: 1,
		},
		{
			name:            "When_no_part_commits_the_upload_then_should_rewrite_the_whole_file_in_one_stream",
			dp:              &largeFileDataPlane{content: previous, neverCommit: true},
			wantContent:     data,
			wantParts:       5,
			wantWholeWrites: 1,
		},
		{
			name:            "When_several_parts_report_a_commit_then_should_return_error",
			dp:              &largeFileDataPlane{content: previous, commitEveryPart: true},
			wantErr:         "did not commit the parallel write exactly once",
			wantContent:     previous,
			wantParts:       5,
			wantWholeWrites: 0,
		},
		{
			name:            "When_the_caller_cancels_during_the_parts_then_should_return_the_cancellation_without_a_fallback",
			dp:              &largeFileDataPlane{content: previous},
			cancelOnPart:    true,
			wantErr:         "context canceled",
			wantContent:     previous,
			wantParts:       0,
			wantWholeWrites: 0,
		},
		{
			name:            "When_an_advertising_server_ignores_the_upload_fields_then_should_rewrite_the_whole_file_in_one_stream",
			dp:              &largeFileDataPlane{content: previous, ignoreUploads: true},
			wantContent:     data,
			wantParts:       0,
			wantWholeWrites: 6,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelOnPart {
				tc.dp.onPart, tc.dp.failParts = cancel, true
			}
			session := newFileTestSession(t, tc.dp)
			err := session.WriteFile(ctx, "/home/tenki/big", data)
			if gotErr := fmt.Sprint(err); (tc.wantErr == "") != (err == nil) || !strings.Contains(gotErr, tc.wantErr) {
				t.Fatalf("WriteFile error = %v, want %q", err, tc.wantErr)
			}
			if !bytes.Equal(tc.dp.content, tc.wantContent) {
				t.Fatalf("file holds %d bytes, want the %d expected bytes", len(tc.dp.content), len(tc.wantContent))
			}
			if tc.dp.parallelParts != tc.wantParts || tc.dp.streamWrites != tc.wantWholeWrites {
				t.Fatalf("parallel parts = %d, whole-file streams = %d; want %d and %d",
					tc.dp.parallelParts, tc.dp.streamWrites, tc.wantParts, tc.wantWholeWrites)
			}
		})
	}
}

func TestWriteFileSkipsPartsAfterTheSandboxRefusedThem(t *testing.T) {
	for _, tc := range []struct {
		name string
		dp   *largeFileDataPlane
	}{
		{name: "When_the_server_ignores_the_upload_fields_then_should_skip_parts_on_later_writes", dp: &largeFileDataPlane{ignoreUploads: true}},
		{name: "When_the_guest_refuses_parts_then_should_skip_parts_on_later_writes", dp: &largeFileDataPlane{refuseParallel: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dp := tc.dp
			session := newFileTestSession(t, dp)
			data := bytes.Repeat([]byte("0123456789abcdef"), (maxUnaryFileBytes+3<<20)/16)
			if err := session.WriteFile(t.Context(), "/home/tenki/big", data); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			before := dp.streamWrites
			if err := session.WriteFile(t.Context(), "/home/tenki/big", data); err != nil {
				t.Fatalf("second WriteFile: %v", err)
			}
			if dp.streamWrites != before+1 {
				t.Fatalf("whole-file streams went %d -> %d; want later writes to skip the parallel attempt", before, dp.streamWrites)
			}
		})
	}
}

func TestReadFileStreamsWhenTheReportedSizeIsZeroOrImplausible(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcdef"), (maxUnaryFileBytes+1<<20)/16)
	for _, reported := range []int64{0, parallelReadMaxBytes + 1, 1 << 50} {
		dp := &largeFileDataPlane{content: data, tooLargeSize: &reported}
		session := newFileTestSession(t, dp)
		got, err := session.ReadFile(t.Context(), "/home/tenki/big")
		if err != nil {
			t.Fatalf("reported %d: ReadFile: %v", reported, err)
		}
		if dp.rangeReads != 0 || dp.streamReads != 1 || !bytes.Equal(got, data) {
			t.Fatalf("reported %d: range reads = %d, stream reads = %d, want one whole-file stream", reported, dp.rangeReads, dp.streamReads)
		}
	}
}

func Test_Session_WriteFileStream_Properties(t *testing.T) {
	handlers := map[int64]*Session{}
	for _, delta := range []int64{-1, 0, 1} {
		handlers[delta] = newFileTestSession(t, &writeFaultHandler{delta: delta})
	}
	ctx := t.Context()
	rapid.Check(t, func(t *rapid.T) {
		text := "🌍" + rapid.String().Draw(t, "text")
		delta := rapid.Int64Range(-1, 1).Draw(t, "delta")
		width := rapid.IntRange(1, 8).Draw(t, "width")
		var readers []io.Reader
		for part := range slices.Chunk([]byte(text), width) {
			readers = append(readers, bytes.NewReader(part))
		}
		err := handlers[delta].WriteFileStream(ctx, "/out", io.MultiReader(readers...))
		var want error
		if delta != 0 {
			want = ErrIncompleteWrite
		}
		if !errors.Is(err, want) {
			t.Fatalf("write: %v want %v", err, want)
		}
	})
}
