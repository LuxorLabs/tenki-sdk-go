package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
)

type FileInfo struct {
	Path           string
	Size           int64
	Mode           uint32
	IsDir          bool
	ModifiedUnixNs int64
	IsSymlink      bool
	SymlinkTarget  string
}

type ListOptions struct {
	IncludeHidden bool
	// User is the guest account the call acts as, such as "root"; empty uses the session's default user.
	User string
}

type WriteStreamOptions struct {
	Mode     uint32
	Truncate bool
	Sync     bool
	// Privileged writes outside the workdir as root; setuid, setgid and sticky bits are never applied.
	Privileged bool
	// User is the guest account the write acts as, such as "root"; empty uses the session's default user.
	User string
}

func (s *Session) ReadFileStream(ctx context.Context, path string, opts ...FileOption) (io.ReadCloser, error) {
	return s.ReadStream(ctx, path, 0, 0, opts...)
}

func (s *Session) ReadStream(ctx context.Context, path string, offset, length int64, opts ...FileOption) (io.ReadCloser, error) {
	fileCfg := newFileConfig(opts)
	if err := s.requireFileUser(ctx, fileCfg.user); err != nil {
		return nil, err
	}
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return nil, err
	}
	stream, err := dp.ReadFileStream(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamRequest{Request: &sandboxv1.ReadFileStreamRequest{
		SessionId: s.ID,
		Path:      path,
		Offset:    offset,
		Length:    length,
		User:      fileCfg.user,
	}}))
	if err != nil {
		return nil, mapError(err)
	}

	pr, pw := io.Pipe()
	go func() {
		defer stream.Close()
		for stream.Receive() {
			msg := stream.Msg()
			frame := msg.GetResponse()
			if len(frame.GetData()) > 0 {
				if _, err := pw.Write(frame.GetData()); err != nil {
					_ = pw.CloseWithError(err)
					return
				}
			}
			if frame.GetEof() {
				_ = pw.Close()
				return
			}
		}
		if err := stream.Err(); err != nil {
			_ = pw.CloseWithError(mapError(err))
			return
		}
		_ = pw.Close()
	}()

	return pr, nil
}

// WriteFileStream needs no TS-style early-abort/buffering guard: Write sends
// synchronously, so an early server reject stops io.Copy at the next Send and
// surfaces the server's error.
func (s *Session) WriteFileStream(ctx context.Context, path string, r io.Reader, opts ...FileOption) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w, err := s.WriteStream(ctx, path, WriteStreamOptions{Truncate: true, User: newFileConfig(opts).user})
	if err != nil {
		return err
	}
	if _, copyErr := io.Copy(w, r); copyErr != nil {
		cancel() // abort the RPC so the server discards the partial write (SC-012)
		_ = w.Close()
		return copyErr
	}
	return w.Close()
}

func (s *Session) WriteStream(ctx context.Context, path string, opts ...WriteStreamOptions) (io.WriteCloser, error) {
	cfg := WriteStreamOptions{Mode: 0o644, Truncate: true}
	if len(opts) > 0 {
		cfg = opts[0]
		if cfg.Mode == 0 {
			cfg.Mode = 0o644
		}
	}

	if err := s.requireFileUser(ctx, cfg.User); err != nil {
		return nil, err
	}
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return nil, err
	}
	return s.openWriteStream(ctx, dp, path, cfg, nil)
}

// writePart marks a write stream as one part of a parallel write.
type writePart struct {
	uploadID  string
	offset    int64
	totalSize int64
}

// openWriteStream starts a write stream on dp: a whole file, or one part of a parallel write.
func (s *Session) openWriteStream(
	ctx context.Context, dp sandboxv1connect.SandboxSessionDataPlaneServiceClient, path string, cfg WriteStreamOptions, part *writePart,
) (*fileStreamWriter, error) {
	start := &sandboxv1.WriteFileStreamStart{
		SessionId:  s.ID,
		Path:       path,
		Mode:       cfg.Mode,
		Truncate:   cfg.Truncate,
		Sync:       cfg.Sync,
		Privileged: cfg.Privileged,
		User:       cfg.User,
	}
	if part != nil {
		start.UploadId, start.Offset, start.TotalSize = part.uploadID, part.offset, part.totalSize
	}
	stream := dp.WriteFileStream(ctx)
	if err := stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest{Frame: &sandboxv1.WriteFileStreamRequest{
		Payload: &sandboxv1.WriteFileStreamRequest_Start{Start: start},
	}}); err != nil {
		return nil, mapWriteError(err)
	}
	return &fileStreamWriter{stream: stream, path: path}, nil
}

// parallelWriteOutcome tells the caller to write one stream on anything but done: unsupported when the sandbox wrote
// a part as the whole file, so the file must be written again; part failed when the upload was not committed.
type parallelWriteOutcome int

const (
	parallelWriteDone parallelWriteOutcome = iota
	parallelWriteUnsupported
	parallelWriteSingleLane
	parallelWritePartFailed
)

// writeFileParallel writes data as concurrent parts over several data-plane connections; the sandbox assembles
// them in one temp file and renames it into place once every part has arrived.
func (s *Session) writeFileParallel(ctx context.Context, path string, data []byte, mode uint32) (parallelWriteOutcome, error) {
	size := int64(len(data))
	clients, err := s.dataPlaneLaneClients(ctx, parallelLaneCount(size))
	if err != nil {
		return 0, err
	}
	if len(clients) < 2 {
		return parallelWriteSingleLane, nil
	}
	uploadID, err := newUploadID()
	if err != nil {
		return 0, err
	}
	laneCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg        sync.WaitGroup
		errOnce   sync.Once
		firstErr  error
		mu        sync.Mutex
		responses []*sandboxv1.WriteFileStreamResponse
	)
	for lane, dp := range clients {
		offset, end := parallelRange(size, len(clients), lane)
		if offset >= end {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := s.writePartTo(laneCtx, dp, path, data[offset:end], mode, &writePart{uploadID: uploadID, offset: offset, totalSize: size})
			if err != nil {
				errOnce.Do(func() { firstErr = err; cancel() })
				return
			}
			mu.Lock()
			responses = append(responses, resp)
			mu.Unlock()
		}()
	}
	wg.Wait()
	if firstErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, mapError(ctxErr)
		}
		if strings.Contains(firstErr.Error(), "does not support parallel file writes") {
			return parallelWriteUnsupported, nil
		}
		return parallelWritePartFailed, nil
	}
	committed := 0
	for _, resp := range responses {
		if resp.GetUploadId() != uploadID {
			return parallelWriteUnsupported, nil
		}
		if resp.GetCommitted() {
			committed++
		}
	}
	// Fall back to one stream when no part committed: the upload was never renamed into place.
	if committed == 0 {
		return parallelWritePartFailed, nil
	}
	if committed != 1 {
		return 0, fmt.Errorf("%w: %s: the sandbox did not commit the parallel write exactly once", ErrIncompleteWrite, path)
	}
	return parallelWriteDone, nil
}

func (s *Session) writePartTo(
	ctx context.Context, dp sandboxv1connect.SandboxSessionDataPlaneServiceClient, path string, data []byte, mode uint32, part *writePart,
) (*sandboxv1.WriteFileStreamResponse, error) {
	w, err := s.openWriteStream(ctx, dp, path, WriteStreamOptions{Mode: mode, Truncate: true}, part)
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(data); err != nil {
		_ = w.Close()
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return w.result, nil
}

func newUploadID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (s *Session) Stat(ctx context.Context, path string, opts ...FileOption) (*FileInfo, error) {
	if err := s.requireFileUser(ctx, newFileConfig(opts).user); err != nil {
		return nil, err
	}
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := dp.Stat(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceStatRequest{Request: &sandboxv1.StatRequest{
		SessionId: s.ID,
		Path:      path,
		User:      newFileConfig(opts).user,
	}}))
	if err != nil {
		return nil, mapError(err)
	}
	return fileInfoFromStatResponse(path, resp.Msg.GetResponse())
}

// fileInfoFromStatResponse converts a data-plane stat response into a
// FileInfo, surfacing exists=false as ErrFileNotFound instead of a zeroed
// FileInfo for a path that is not there. A nil response is treated as
// not-found (proto getters are nil-safe); keep using the getters here.
func fileInfoFromStatResponse(path string, stat *sandboxv1.StatResponse) (*FileInfo, error) {
	if !stat.GetExists() {
		return nil, fmt.Errorf("%w: %s", ErrFileNotFound, path)
	}
	return &FileInfo{
		Path:           path,
		Size:           stat.GetSize(),
		Mode:           stat.GetMode(),
		IsDir:          stat.GetIsDir(),
		ModifiedUnixNs: stat.GetModifiedUnixNs(),
		IsSymlink:      stat.GetIsSymlink(),
		SymlinkTarget:  stat.GetSymlinkTarget(),
	}, nil
}

func (s *Session) Mkdir(ctx context.Context, path string, opts ...FileOption) error {
	if err := s.requireFileUser(ctx, newFileConfig(opts).user); err != nil {
		return err
	}
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return err
	}
	_, err = dp.Mkdir(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceMkdirRequest{Request: &sandboxv1.MkdirRequest{
		SessionId: s.ID,
		Path:      path,
		Mode:      0o755,
		Recursive: true,
		User:      newFileConfig(opts).user,
	}}))
	return mapError(err)
}

func (s *Session) Remove(ctx context.Context, path string, opts ...FileOption) error {
	if err := s.requireFileUser(ctx, newFileConfig(opts).user); err != nil {
		return err
	}
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return err
	}
	_, err = dp.Remove(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceRemoveRequest{Request: &sandboxv1.RemoveRequest{
		SessionId: s.ID,
		Path:      path,
		Recursive: true,
		User:      newFileConfig(opts).user,
	}}))
	return mapError(err)
}

func (s *Session) List(ctx context.Context, path string, opts ...ListOptions) ([]FileInfo, error) {
	cfg := ListOptions{}
	if len(opts) > 0 {
		cfg = opts[0]
	}
	if err := s.requireFileUser(ctx, cfg.User); err != nil {
		return nil, err
	}
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := dp.List(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceListRequest{Request: &sandboxv1.ListRequest{
		SessionId:     s.ID,
		Path:          path,
		IncludeHidden: cfg.IncludeHidden,
		User:          cfg.User,
	}}))
	if err != nil {
		return nil, mapError(err)
	}
	entries := make([]FileInfo, 0, len(resp.Msg.GetResponse().GetEntries()))
	for _, entry := range resp.Msg.GetResponse().GetEntries() {
		if entry == nil {
			continue
		}
		entries = append(entries, FileInfo{
			Path:           entry.GetName(),
			Size:           entry.GetSize(),
			Mode:           entry.GetMode(),
			IsDir:          entry.GetIsDir(),
			ModifiedUnixNs: entry.GetModifiedUnixNs(),
		})
	}
	return entries, nil
}

const (
	parallelLanes        = 8
	parallelMinPartBytes = 8 << 20
	// Larger files are read over one stream instead of allocating the size the sandbox reports up front.
	parallelReadMaxBytes = 1 << 30
)

func parallelRange(size int64, lanes, lane int) (int64, int64) {
	part := (size + int64(lanes) - 1) / int64(lanes)
	offset := min(size, int64(lane)*part)
	return offset, min(size, offset+part)
}

func parallelLaneCount(size int64) int {
	return int(min(parallelLanes, max(1, (size+parallelMinPartBytes-1)/parallelMinPartBytes)))
}

// readFileParallel reads size bytes of path as byte ranges over several data-plane connections at once.
// ok is false when a range failed, or the file changed during the read, so the caller can fall back to one stream.
func (s *Session) readFileParallel(ctx context.Context, path string, size int64) (data []byte, ok bool, err error) {
	// Each lane opens the path itself, so a replace between their opens would mix two versions of the file.
	before, err := s.Stat(ctx, path)
	if err != nil || before.Size != size {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, false, mapError(ctxErr)
		}
		return nil, false, nil
	}
	clients, err := s.dataPlaneLaneClients(ctx, parallelLaneCount(size))
	if err != nil {
		return nil, false, err
	}
	buf := make([]byte, size)
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg     sync.WaitGroup
		failed atomic.Bool
	)
	abandon := func() {
		failed.Store(true)
		cancel()
	}
	for lane, dp := range clients {
		offset, end := parallelRange(size, len(clients), lane)
		if offset >= end {
			continue
		}
		wg.Go(func() {
			if !s.readFileRange(ctx, dp, path, size, buf, offset, end) {
				abandon()
			}
		})
	}
	wg.Wait()
	if err := parent.Err(); err != nil {
		return nil, false, mapError(err)
	}
	if failed.Load() {
		return nil, false, nil
	}
	after, err := s.Stat(parent, path)
	if err != nil || after.Size != size || after.ModifiedUnixNs != before.ModifiedUnixNs {
		return nil, false, nil
	}
	return buf, true, nil
}

// readFileRange fills buf[offset:end] from one ranged stream; false means the range failed or the file size changed.
func (s *Session) readFileRange(
	ctx context.Context,
	dp sandboxv1connect.SandboxSessionDataPlaneServiceClient,
	path string,
	size int64,
	buf []byte,
	offset, end int64,
) bool {
	req := &sandboxv1.ReadFileStreamRequest{SessionId: s.ID, Path: path, Offset: offset, Length: end - offset}
	stream, err := dp.ReadFileStream(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamRequest{Request: req}))
	if err != nil {
		return false
	}
	defer func() { _ = stream.Close() }()
	at := offset
	for stream.Receive() {
		frame := stream.Msg().GetResponse()
		chunk := frame.GetData()
		if frame.GetTotalSize() != size || at+int64(len(chunk)) > end {
			return false
		}
		at += int64(copy(buf[at:], chunk))
		if frame.GetEof() {
			break
		}
	}
	return stream.Err() == nil && at == end
}

// maxUnaryFileBytes is the data plane's unary ReadFile/WriteFile limit; larger content goes over the stream RPCs.
const maxUnaryFileBytes = 32 << 20

// writeStreamFrameBytes bounds one WriteFileStream data frame, matching the guest's 1 MiB read-stream chunks.
const writeStreamFrameBytes = 1 << 20

// largeWriteTarget returns the mode a large write keeps, an existing file's permission bits as unary WriteFile does,
// and whether the server accepts parallel write parts.
func (s *Session) largeWriteTarget(ctx context.Context, path, user string) (mode uint32, parallel bool, err error) {
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return 0, false, err
	}
	resp, err := dp.Stat(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceStatRequest{Request: &sandboxv1.StatRequest{
		SessionId: s.ID,
		Path:      path,
		User:      user,
	}}))
	if err != nil {
		return 0, false, mapError(err)
	}
	stat := resp.Msg.GetResponse()
	if !stat.GetExists() || stat.GetIsDir() {
		return 0o644, stat.GetSupportsParallelFileWrites(), nil
	}
	return stat.GetMode() & 0o777, stat.GetSupportsParallelFileWrites(), nil
}

type fileStreamWriter struct {
	stream *connect.ClientStreamForClient[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest, sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse]
	path   string
	mu     sync.Mutex
	sent   int64
	closed bool
	err    error
	result *sandboxv1.WriteFileStreamResponse
}

func (w *fileStreamWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		if w.err != nil {
			return 0, w.err
		}
		return 0, io.ErrClosedPipe
	}
	written := 0
	for written < len(p) {
		data := append([]byte(nil), p[written:min(len(p), written+writeStreamFrameBytes)]...)
		if err := w.stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest{Frame: &sandboxv1.WriteFileStreamRequest{
			Payload: &sandboxv1.WriteFileStreamRequest_Data{Data: data},
		}}); err != nil {
			if errors.Is(err, io.EOF) {
				// The server already responded; its error is only available from CloseAndReceive.
				w.closed = true
				if _, closeErr := w.stream.CloseAndReceive(); closeErr != nil {
					w.err = mapWriteError(closeErr)
				} else {
					// p was not fully sent, so the write must fail even though the server reported success.
					w.err = fmt.Errorf("%w: %w: server ended the write stream before all data was sent", ErrStreamClosed, io.ErrClosedPipe)
				}
				return written, w.err
			}
			return written, mapWriteError(err)
		}
		written += len(data)
		w.sent += int64(len(data))
	}
	return written, nil
}

func (w *fileStreamWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return w.err
	}
	return w.closeLocked()
}

func (w *fileStreamWriter) closeLocked() error {
	w.closed = true
	resp, err := w.stream.CloseAndReceive()
	switch {
	case err != nil:
		w.err = mapWriteError(err)
	case resp.Msg.GetResponse().GetBytesWritten() != w.sent:
		w.err = incompleteWriteError(w.path, w.sent, resp.Msg.GetResponse().GetBytesWritten())
	default:
		w.result = resp.Msg.GetResponse()
	}
	return w.err
}
