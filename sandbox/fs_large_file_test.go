package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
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
	rangeReads    int
	// reportedSizeDelta makes ranged reads report a different file size, as if the file changed mid-read.
	reportedSizeDelta int64
	// ignoreUploads answers parts like a server that predates parallel writes; refuseParallel like an old guest.
	ignoreUploads  bool
	refuseParallel bool
	// legacyStat stats like a server that predates parallel writes, which never advertises them.
	legacyStat bool
	// failWholeFileStreams fails every write stream that is not a part, leaving the file as it was.
	failWholeFileStreams bool
	// failParts fails every part as if its connection dropped; onPart runs when a part arrives.
	failParts bool
	onPart    func()
	// neverCommit and commitEveryPart misreport which part committed the upload.
	neverCommit     bool
	commitEveryPart bool
	// statDir stats the path as a directory; statErr fails every stat.
	statDir        bool
	statErr        error
	parallelParts  int
	upload         []byte
	uploadReceived int64
	// failRanges makes ranged reads past the first range fail, as if their connection dropped.
	failRanges bool
	// failStreams makes every ReadFileStream fail, ranged or whole-file.
	failStreams bool
	// onRangeRead runs when a ranged read starts.
	onRangeRead func()
	// tooLargeSize overrides the size_bytes a refused unary ReadFile reports.
	tooLargeSize *int64
	// fileMode is the existing file's stat mode; zero means none exists until content is set, which stats as 0644.
	fileMode        uint32
	streamStartMode uint32
	// startModes holds the mode of every write stream's start frame, parallel parts included.
	startModes []uint32
	// replacedDuringRead gives every stat a new mtime, as if the file were replaced between stats.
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

func newLargeFileSession(t *testing.T, dp *largeFileDataPlane) *Session {
	t.Helper()
	mux := http.NewServeMux()
	path, service := sandboxv1connect.NewSandboxSessionDataPlaneServiceHandler(dp)
	mux.Handle(path, service)
	server := h2cTestServer(mux)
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
	// 35 MiB in parts of at least 8 MiB.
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
				session := newLargeFileSession(t, dp)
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

func TestReadFileFallsBackToOneStreamWhenTheFileSizeChanges(t *testing.T) {
	dp := &largeFileDataPlane{reportedSizeDelta: 1}
	session := newLargeFileSession(t, dp)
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
	session := newLargeFileSession(t, dp)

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
	session := newLargeFileSession(t, dp)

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
	session := newLargeFileSession(t, dp)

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
	session := newLargeFileSession(t, dp)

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
			mode, parallel, err := newLargeFileSession(t, tc.dp).largeWriteTarget(t.Context(), "/home/tenki/big")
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
			session := newLargeFileSession(t, tc.dp)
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
			session := newLargeFileSession(t, dp)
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
		session := newLargeFileSession(t, dp)
		got, err := session.ReadFile(t.Context(), "/home/tenki/big")
		if err != nil {
			t.Fatalf("reported %d: ReadFile: %v", reported, err)
		}
		if dp.rangeReads != 0 || dp.streamReads != 1 || !bytes.Equal(got, data) {
			t.Fatalf("reported %d: range reads = %d, stream reads = %d, want one whole-file stream", reported, dp.rangeReads, dp.streamReads)
		}
	}
}
