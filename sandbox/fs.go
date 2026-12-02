package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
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
}

type WriteStreamOptions struct {
	Mode     uint32
	Truncate bool
	Sync     bool
	// Privileged writes outside the workdir as root; setuid, setgid and sticky bits are never applied.
	Privileged bool
}

func (s *Session) ReadFileStream(ctx context.Context, path string) (io.ReadCloser, error) {
	return s.ReadStream(ctx, path, 0, 0)
}

func (s *Session) ReadStream(ctx context.Context, path string, offset, length int64) (io.ReadCloser, error) {
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return nil, err
	}
	stream, err := dp.ReadFileStream(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceReadFileStreamRequest{Request: &sandboxv1.ReadFileStreamRequest{
		SessionId: s.ID,
		Path:      path,
		Offset:    offset,
		Length:    length,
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
func (s *Session) WriteFileStream(ctx context.Context, path string, r io.Reader) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w, err := s.WriteStream(ctx, path, WriteStreamOptions{Truncate: true})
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

	dp, err := s.dataPlane(ctx)
	if err != nil {
		return nil, err
	}
	stream := dp.WriteFileStream(ctx)
	if err := stream.Send(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest{Frame: &sandboxv1.WriteFileStreamRequest{
		Payload: &sandboxv1.WriteFileStreamRequest_Start{
			Start: &sandboxv1.WriteFileStreamStart{
				SessionId:  s.ID,
				Path:       path,
				Mode:       cfg.Mode,
				Truncate:   cfg.Truncate,
				Sync:       cfg.Sync,
				Privileged: cfg.Privileged,
			},
		},
	}}); err != nil {
		return nil, mapWriteError(err)
	}
	return &fileStreamWriter{stream: stream, path: path}, nil
}

func (s *Session) Stat(ctx context.Context, path string) (*FileInfo, error) {
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := dp.Stat(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceStatRequest{Request: &sandboxv1.StatRequest{
		SessionId: s.ID,
		Path:      path,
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

func (s *Session) Mkdir(ctx context.Context, path string) error {
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return err
	}
	_, err = dp.Mkdir(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceMkdirRequest{Request: &sandboxv1.MkdirRequest{
		SessionId: s.ID,
		Path:      path,
		Mode:      0o755,
		Recursive: true,
	}}))
	return mapError(err)
}

func (s *Session) Remove(ctx context.Context, path string) error {
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return err
	}
	_, err = dp.Remove(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceRemoveRequest{Request: &sandboxv1.RemoveRequest{
		SessionId: s.ID,
		Path:      path,
		Recursive: true,
	}}))
	return mapError(err)
}

func (s *Session) List(ctx context.Context, path string, opts ...ListOptions) ([]FileInfo, error) {
	cfg := ListOptions{}
	if len(opts) > 0 {
		cfg = opts[0]
	}
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := dp.List(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceListRequest{Request: &sandboxv1.ListRequest{
		SessionId:     s.ID,
		Path:          path,
		IncludeHidden: cfg.IncludeHidden,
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
	parallelReadLanes        = 8
	parallelReadMinPartBytes = 8 << 20
	// Larger files are read over one stream instead of allocating the size the sandbox reports up front.
	parallelReadMaxBytes = 1 << 30
)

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
	lanes := int(min(parallelReadLanes, max(1, (size+parallelReadMinPartBytes-1)/parallelReadMinPartBytes)))
	clients, err := s.dataPlaneLaneClients(ctx, lanes)
	if err != nil {
		return nil, false, err
	}
	part := (size + int64(len(clients)) - 1) / int64(len(clients))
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
		offset := int64(lane) * part
		end := min(size, offset+part)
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

// overwriteMode keeps an existing file's permission bits, which unary WriteFile preserves but WriteFileStream's
// temp-and-rename replaces with the requested mode.
func (s *Session) overwriteMode(ctx context.Context, path string) (uint32, error) {
	info, err := s.Stat(ctx, path)
	if errors.Is(err, ErrFileNotFound) {
		return 0o644, nil
	}
	if err != nil {
		return 0, err
	}
	if info.IsDir {
		return 0o644, nil
	}
	return info.Mode & 0o777, nil
}

type fileStreamWriter struct {
	stream *connect.ClientStreamForClient[sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamRequest, sandboxv1.SandboxSessionDataPlaneServiceWriteFileStreamResponse]
	path   string
	mu     sync.Mutex
	sent   int64
	closed bool
	err    error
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
	}
	return w.err
}
