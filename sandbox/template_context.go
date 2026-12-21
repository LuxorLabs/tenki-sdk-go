package sandbox

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

// templateContextEpoch is the mtime of every archived entry, so the archive hash depends only on content.
var templateContextEpoch = time.Unix(946684800, 0)

// LocalContext is a directory on this machine uploaded as the build context that copy steps read from.
type LocalContext struct {
	// Dir is the context root; empty means the current directory.
	Dir string
	// Paths limits the archive to these context-relative paths; empty means the copy step sources, or the whole
	// directory for UploadTemplateContext.
	Paths []string
	// Ignore adds .dockerignore-style rules after the directory's .dockerignore and .luxorignore.
	Ignore []string
	// dockerfile, from LocalContextToUpload, is checked by the server before the archive is uploaded.
	dockerfile *sandboxv1.TemplateDockerfile
}

// TemplateContextArchive is an uploaded build context, reusable by its SHA-256 until it expires.
type TemplateContextArchive struct {
	SHA256      string
	WorkspaceID string
	SizeBytes   int64
	CreatedAt   time.Time
	ExpiresAt   time.Time
	// Uploaded is false when the workspace already had this archive and no bytes were sent.
	Uploaded bool
}

// WithLocalContext sets the directory for copy steps. Create and update skip the upload
// when there are no explicit paths, copy sources or Dockerfile context.
func (s TemplateSpec) WithLocalContext(local LocalContext) TemplateSpec {
	next := s.with(func(spec *sandboxv1.TemplateBuildSpec) {
		if spec.GetContext().GetSource().GetUpload() == nil {
			spec.Context = nil
		}
	})
	next.local = &LocalContext{
		Dir:    local.Dir,
		Paths:  append([]string(nil), local.Paths...),
		Ignore: append([]string(nil), local.Ignore...),
	}
	return next
}

// WithUploadedContext uses an archive already uploaded with UploadTemplateContext as the build context.
func (s TemplateSpec) WithUploadedContext(sha256 string) TemplateSpec {
	next := s.with(func(spec *sandboxv1.TemplateBuildSpec) {
		if spec.GetContext().GetSource().GetUpload() == nil {
			spec.Context = &sandboxv1.TemplateContext{}
		}
		spec.Context.Source = &sandboxv1.TemplateContextSource{
			Source: &sandboxv1.TemplateContextSource_Upload{Upload: &sandboxv1.TemplateUploadedContext{Sha256: strings.TrimSpace(sha256)}},
		}
	})
	next.local = nil
	return next
}

// LocalContextToUpload reports the paths CreateTemplate and UpdateTemplate upload.
// Copy steps use the current directory when no context is set.
func (s TemplateSpec) LocalContextToUpload() (LocalContext, bool) {
	spec := s.protoSpec()
	var local LocalContext
	switch {
	case s.local != nil:
		local = *s.local
	case spec.GetContext() == nil && len(copySources(spec)) > 0:
	default:
		return LocalContext{}, false
	}
	if len(local.Paths) == 0 {
		local.Paths = copySources(spec)
	}
	if len(local.Paths) == 0 && dockerfileReadsContext(spec.GetDockerfile().GetContent()) {
		local.Paths = []string{"."}
	}
	if len(local.Paths) == 0 {
		return LocalContext{}, false
	}
	local.dockerfile = spec.GetDockerfile()
	return local, true
}

func copySources(spec *sandboxv1.TemplateBuildSpec) []string {
	var sources []string
	for _, step := range spec.GetSteps() {
		if copyStep := step.GetCopy(); copyStep != nil {
			sources = append(sources, copyStep.GetSrc())
		}
	}
	return sources
}

// withUploadedLocalContext uploads the spec's local context, if any, and points the spec at the uploaded archive.
func (c *Client) withUploadedLocalContext(ctx context.Context, spec TemplateSpec, workspaceID string) (TemplateSpec, error) {
	local, ok := spec.LocalContextToUpload()
	if !ok {
		return spec, nil
	}
	archive, err := c.uploadTemplateContext(ctx, local, workspaceID)
	if err != nil {
		return TemplateSpec{}, err
	}
	return spec.WithUploadedContext(archive.SHA256), nil
}

// UploadTemplateContext archives a local directory and uploads it as a build context, skipping the upload when the
// workspace already has an identical archive. Pass WithWorkspaceID to pick the workspace.
func (c *Client) UploadTemplateContext(ctx context.Context, local LocalContext, opts ...TemplateOption) (*TemplateContextArchive, error) {
	cfg := defaultTemplateConfig()
	for _, opt := range opts {
		if opt != nil {
			opt.applyTemplate(&cfg)
		}
	}
	if len(local.Paths) == 0 {
		local.Paths = []string{"."}
	}
	return c.uploadTemplateContext(ctx, local, strings.TrimSpace(cfg.workspaceID))
}

func (c *Client) uploadTemplateContext(ctx context.Context, local LocalContext, workspaceID string) (*TemplateContextArchive, error) {
	file, err := os.CreateTemp("", "luxor-build-context-*.tar.gz")
	if err != nil {
		return nil, fmt.Errorf("sandbox: create build context archive: %w", err)
	}
	defer func() {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}()
	sum, size, err := writeTemplateContextArchive(file, local)
	if err != nil {
		return nil, err
	}

	got, err := c.sandbox.GetTemplateContext(ctx, connect.NewRequest(&sandboxv1.GetTemplateContextRequest{WorkspaceId: workspaceID, Sha256: sum}))
	if err == nil {
		return templateContextArchiveFromProto(got.Msg.GetContext(), false), nil
	}
	if connect.CodeOf(err) != connect.CodeNotFound {
		return nil, mapError(err)
	}
	begun, err := c.sandbox.BeginTemplateContextUpload(ctx, connect.NewRequest(&sandboxv1.BeginTemplateContextUploadRequest{
		WorkspaceId: workspaceID, Sha256: sum, SizeBytes: size, Dockerfile: local.dockerfile,
	}))
	if err != nil {
		return nil, mapError(err)
	}
	if begun.Msg.GetUploadId() == "" {
		return templateContextArchiveFromProto(begun.Msg.GetContext(), false), nil
	}
	partSize := begun.Msg.GetPartSizeBytes()
	buf := make([]byte, partSize)
	for part := int32(1); part <= begun.Msg.GetPartCount(); part++ {
		n, err := io.ReadFull(io.NewSectionReader(file, int64(part-1)*partSize, partSize), buf)
		if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("sandbox: read build context archive: %w", err)
		}
		if _, err := c.sandbox.UploadTemplateContextPart(ctx, connect.NewRequest(&sandboxv1.UploadTemplateContextPartRequest{
			WorkspaceId: workspaceID, Sha256: sum, UploadId: begun.Msg.GetUploadId(), PartNumber: part, Data: buf[:n],
		})); err != nil {
			return nil, mapError(err)
		}
	}
	done, err := c.sandbox.CompleteTemplateContextUpload(ctx, connect.NewRequest(&sandboxv1.CompleteTemplateContextUploadRequest{
		WorkspaceId: workspaceID, Sha256: sum, UploadId: begun.Msg.GetUploadId(),
	}))
	if err != nil {
		return nil, mapError(err)
	}
	return templateContextArchiveFromProto(done.Msg.GetContext(), true), nil
}

func templateContextArchiveFromProto(archive *sandboxv1.TemplateContextArchive, uploaded bool) *TemplateContextArchive {
	return &TemplateContextArchive{
		SHA256:      archive.GetSha256(),
		WorkspaceID: archive.GetWorkspaceId(),
		SizeBytes:   archive.GetSizeBytes(),
		CreatedAt:   protoTimestamp(archive.GetCreatedAt()),
		ExpiresAt:   protoTimestamp(archive.GetExpiresAt()),
		Uploaded:    uploaded,
	}
}

type contextEntry struct {
	name   string
	source string
	mode   fs.FileMode
	link   string
	size   int64
}

// writeTemplateContextArchive writes a gzip tar of the context to w and returns its SHA-256 and size. Entries are
// sorted with fixed owners, mtimes and modes, so the same files always produce the same archive.
func writeTemplateContextArchive(w io.Writer, local LocalContext) (string, int64, error) {
	entries, err := collectContextEntries(local)
	if err != nil {
		return "", 0, err
	}
	hash := sha256.New()
	counter := &countingWriter{w: io.MultiWriter(w, hash)}
	gz, err := gzip.NewWriterLevel(counter, gzip.DefaultCompression)
	if err != nil {
		return "", 0, err
	}
	archive := tar.NewWriter(gz)
	for _, entry := range entries {
		if err := writeContextEntry(archive, entry); err != nil {
			return "", 0, err
		}
	}
	if err := archive.Close(); err != nil {
		return "", 0, err
	}
	if err := gz.Close(); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(hash.Sum(nil)), counter.n, nil
}

func writeContextEntry(archive *tar.Writer, entry contextEntry) error {
	header := &tar.Header{Name: entry.name, ModTime: templateContextEpoch, Format: tar.FormatPAX}
	switch {
	case entry.mode.IsDir():
		header.Typeflag, header.Name, header.Mode = tar.TypeDir, entry.name+"/", 0o755
	case entry.mode&fs.ModeSymlink != 0:
		header.Typeflag, header.Linkname, header.Mode = tar.TypeSymlink, entry.link, 0o777
	default:
		header.Typeflag, header.Size, header.Mode = tar.TypeReg, entry.size, 0o644
		if entry.mode&0o111 != 0 {
			header.Mode = 0o755
		}
	}
	if err := archive.WriteHeader(header); err != nil {
		return fmt.Errorf("sandbox: archive %s: %w", entry.name, err)
	}
	if header.Typeflag != tar.TypeReg {
		return nil
	}
	file, err := os.Open(entry.source)
	if err != nil {
		return fmt.Errorf("sandbox: archive %s: %w", entry.name, err)
	}
	defer file.Close()
	if _, err := io.CopyN(archive, file, entry.size); err != nil {
		return fmt.Errorf("sandbox: archive %s changed while it was read: %w", entry.name, err)
	}
	return nil
}

func collectContextEntries(local LocalContext) ([]contextEntry, error) {
	root := local.Dir
	if root == "" {
		root = "."
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if info, err := os.Stat(root); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("sandbox: build context %s is not a directory", root)
	}
	var rules []string
	for _, name := range []string{".dockerignore", ".luxorignore"} {
		lines, err := readIgnoreFile(filepath.Join(root, name))
		if err != nil {
			return nil, err
		}
		rules = append(rules, lines...)
	}
	matcher, err := newIgnoreMatcher(append(rules, local.Ignore...))
	if err != nil {
		return nil, err
	}

	entries := map[string]contextEntry{}
	for _, raw := range local.Paths {
		src := path.Clean(filepath.ToSlash(strings.TrimSpace(raw)))
		if message := contextRelativePathViolation(src); message != "" {
			return nil, fmt.Errorf("sandbox: copy source %q: %s", raw, message)
		}
		before := len(entries)
		if err := walkContextSource(root, src, matcher, entries); err != nil {
			return nil, err
		}
		if len(entries) == before && !contextHasPath(entries, src) {
			return nil, fmt.Errorf("sandbox: copy source %q matches no files in %s after ignore rules", raw, root)
		}
	}
	sorted := make([]contextEntry, 0, len(entries))
	for _, entry := range entries {
		sorted = append(sorted, entry)
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].name < sorted[j].name })
	return sorted, nil
}

func contextHasPath(entries map[string]contextEntry, src string) bool {
	if src == "." {
		return len(entries) > 0
	}
	_, ok := entries[src]
	return ok
}

func walkContextSource(root, src string, matcher *ignoreMatcher, entries map[string]contextEntry) error {
	start := filepath.Join(root, filepath.FromSlash(src))
	if _, err := os.Lstat(start); err != nil {
		return fmt.Errorf("sandbox: copy source %q is not in the build context %s", src, root)
	}
	return filepath.WalkDir(start, func(abs string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, abs)
		if err != nil {
			return err
		}
		name := filepath.ToSlash(rel)
		if name == "." {
			return nil
		}
		if matcher.excludes(name) {
			if d.IsDir() && !matcher.hasNegations {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		entry := contextEntry{name: name, source: abs, mode: info.Mode(), size: info.Size()}
		switch {
		case info.IsDir():
		case info.Mode()&fs.ModeSymlink != 0:
			if entry.link, err = os.Readlink(abs); err != nil {
				return err
			}
			if target := filepath.ToSlash(entry.link); path.IsAbs(target) || escapesContext(path.Join(path.Dir(name), target)) {
				return fmt.Errorf("sandbox: symlink %s points outside the build context", name)
			}
		case info.Mode().IsRegular():
		default:
			return nil
		}
		for dir := path.Dir(name); dir != "."; dir = path.Dir(dir) {
			if _, ok := entries[dir]; !ok {
				entries[dir] = contextEntry{name: dir, mode: fs.ModeDir}
			}
		}
		entries[name] = entry
		return nil
	})
}

func escapesContext(name string) bool {
	name = path.Clean(name)
	return name == ".." || strings.HasPrefix(name, "../")
}

func readIgnoreFile(name string) ([]string, error) {
	file, err := os.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var lines []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	return lines, scanner.Err()
}

type ignoreRule struct {
	pattern *regexp.Regexp
	negate  bool
}

type ignoreMatcher struct {
	rules        []ignoreRule
	hasNegations bool
}

// newIgnoreMatcher compiles .dockerignore rules: `#` comments, `*`, `?`, `**`, character classes and `!` exceptions,
// where the last matching rule wins and a rule matching a directory covers everything below it.
func newIgnoreMatcher(lines []string) (*ignoreMatcher, error) {
	matcher := &ignoreMatcher{}
	for _, line := range lines {
		rule := strings.TrimSpace(line)
		if rule == "" || strings.HasPrefix(rule, "#") {
			continue
		}
		negate := strings.HasPrefix(rule, "!")
		if negate {
			rule = strings.TrimSpace(rule[1:])
		}
		if rule == "" {
			continue
		}
		rule = path.Clean(filepath.ToSlash(rule))
		if len(rule) > 1 {
			rule = strings.TrimPrefix(rule, "/")
		}
		pattern, err := regexp.Compile(ignorePatternRegexp(rule))
		if err != nil {
			return nil, fmt.Errorf("sandbox: invalid ignore rule %q: %w", line, err)
		}
		matcher.rules = append(matcher.rules, ignoreRule{pattern: pattern, negate: negate})
		matcher.hasNegations = matcher.hasNegations || negate
	}
	return matcher, nil
}

func ignorePatternRegexp(rule string) string {
	var out strings.Builder
	out.WriteString("^")
	inClass := false
	for i := 0; i < len(rule); i++ {
		ch := rule[i]
		switch {
		case inClass:
			if ch == ']' {
				inClass = false
			}
			if ch == '\\' && i+1 < len(rule) {
				i++
				out.WriteString(regexp.QuoteMeta(string(rule[i])))
				continue
			}
			out.WriteByte(ch)
		case ch == '[':
			inClass = true
			out.WriteByte(ch)
		case ch == '*' && i+1 < len(rule) && rule[i+1] == '*':
			i++
			if i+1 < len(rule) && rule[i+1] == '/' {
				i++
			}
			if i+1 >= len(rule) {
				out.WriteString(".*")
			} else {
				out.WriteString("(.*/)?")
			}
		case ch == '*':
			out.WriteString("[^/]*")
		case ch == '?':
			out.WriteString("[^/]")
		case ch == '\\' && i+1 < len(rule):
			i++
			out.WriteString(regexp.QuoteMeta(string(rule[i])))
		default:
			out.WriteString(regexp.QuoteMeta(string(ch)))
		}
	}
	out.WriteString("$")
	return out.String()
}

func (m *ignoreMatcher) excludes(name string) bool {
	// Inherit only rules that took effect while walking the parent directories.
	matched := make([]bool, len(m.rules))
	excluded := false
	for end := 0; end <= len(name); end++ {
		if end < len(name) && name[end] != '/' {
			continue
		}
		excluded = false
		for i, rule := range m.rules {
			if matched[i] || (rule.negate == excluded && rule.pattern.MatchString(name[:end])) {
				matched[i] = true
				excluded = !rule.negate
			}
		}
	}
	return excluded
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}
