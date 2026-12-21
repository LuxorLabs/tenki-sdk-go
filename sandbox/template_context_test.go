package sandbox

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
	"pgregory.net/rapid"
)

func writeContextFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		full := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func archiveContext(t *testing.T, local LocalContext) (string, []byte) {
	t.Helper()
	var buf bytes.Buffer
	sum, size, err := writeTemplateContextArchive(&buf, local)
	if err != nil {
		t.Fatalf("archive: %v", err)
	}
	if size != int64(buf.Len()) {
		t.Fatalf("size = %d, wrote %d", size, buf.Len())
	}
	return sum, buf.Bytes()
}

func archiveNames(t *testing.T, data []byte) []string {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	reader := tar.NewReader(gz)
	var names []string
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return names
		}
		if err != nil {
			t.Fatal(err)
		}
		if header.Uid != 0 || header.Gid != 0 || !header.ModTime.Equal(templateContextEpoch) {
			t.Fatalf("%s is not normalized: %+v", header.Name, header)
		}
		names = append(names, header.Name)
	}
}

func TestTemplateContextArchiveHashIsStable(t *testing.T) {
	dir := writeContextFiles(t, map[string]string{"app/index.js": "console.log(1)\n", "app/lib/util.js": "x\n"})
	local := LocalContext{Dir: dir, Paths: []string{"./app"}}
	first, _ := archiveContext(t, local)

	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(filepath.Join(dir, "app/index.js"), later, later); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(dir, "app/lib/util.js"), 0o600); err != nil {
		t.Fatal(err)
	}
	if second, _ := archiveContext(t, local); second != first {
		t.Fatalf("hash changed with only mtimes and permissions: %s != %s", second, first)
	}

	if err := os.WriteFile(filepath.Join(dir, "app/index.js"), []byte("console.log(2)\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if changed, _ := archiveContext(t, local); changed == first {
		t.Fatal("hash did not change with the content")
	}
}

func TestTemplateContextArchiveHonoursIgnoreFiles(t *testing.T) {
	dir := writeContextFiles(t, map[string]string{
		".dockerignore":                "# comment\napp/secret.txt\n!app\n**/*.log\n**/node_modules\napp/build\n!app/build/keep.txt\n",
		".luxorignore":                 "app/notes.md\n",
		"app/index.js":                 "1",
		"app/secret.txt":               "s",
		"app/notes.md":                 "n",
		"app/debug.log":                "l",
		"app/node_modules/x/index.js":  "m",
		"app/build/out.js":             "o",
		"app/build/keep.txt":           "k",
		"app/deep/node_modules/y.js":   "m",
		"app/deep/ok.js":               "ok",
		"outside/not-a-copy-source.js": "x",
	})
	_, data := archiveContext(t, LocalContext{Dir: dir, Paths: []string{"app"}, Ignore: []string{"app/deep/ok.js", "!app/deep/ok.js"}})
	want := []string{"app/", "app/build/", "app/build/keep.txt", "app/deep/", "app/deep/ok.js", "app/index.js"}
	if got := archiveNames(t, data); !reflect.DeepEqual(got, want) {
		t.Fatalf("entries = %v, want %v", got, want)
	}
}

func Test_ignoreMatcher_excludes(t *testing.T) {
	for _, tc := range []struct {
		rules []string
		name  string
		want  bool
	}{
		{[]string{"*.md"}, "README.md", true},
		{[]string{"*.md"}, "docs/README.md", false},
		{[]string{"**/*.md"}, "docs/README.md", true},
		{[]string{"/docs"}, "docs/a/b.txt", true},
		{[]string{"docs/*/b.txt"}, "docs/a/b.txt", true},
		{[]string{"f?o"}, "foo", true},
		{[]string{"[a-c].txt"}, "b.txt", true},
		{[]string{"[^a-c].txt"}, "b.txt", false},
		{[]string{"*", "!keep"}, "keep", false},
		{[]string{"*", "!keep", "keep"}, "keep", true},
		{[]string{"app/secret.txt", "!app"}, "app/secret.txt", true},
		{[]string{"*", "!app"}, "app/deep/file.txt", false},
		{[]string{"*", "!app", "app/secret.txt"}, "app/secret.txt", true},
		{[]string{"app/secret.txt", "!app/secret.txt"}, "app/secret.txt", false},
		{[]string{"a.b"}, "axb", false},
	} {
		matcher, err := newIgnoreMatcher(tc.rules)
		require.ErrorIs(t, err, nil)
		assert.Equal(t, tc.want, matcher.excludes(tc.name), "rules %v for %q", tc.rules, tc.name)
	}
}

func Test_ignoreMatcher_excludes_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		parts := rapid.SliceOfN(rapid.StringMatching("[a-z]{1,8}"), 2, 8).Draw(t, "parts")
		file := strings.Join(parts, "/")
		parent := strings.Join(parts[:rapid.IntRange(1, len(parts)-1).Draw(t, "depth")], "/")
		matcher, err := newIgnoreMatcher([]string{file, "!" + parent})
		require.ErrorIs(t, err, nil)
		assert.True(t, matcher.excludes(file))
	})
}

func TestTemplateContextArchiveRejectsUnsafeOrMissingSources(t *testing.T) {
	dir := writeContextFiles(t, map[string]string{"app/index.js": "1", ".dockerignore": "app/ignored.js\n", "app/ignored.js": "i"})
	if err := os.Symlink("../../etc/passwd", filepath.Join(dir, "app/escape")); err != nil {
		t.Fatal(err)
	}
	for name, paths := range map[string][]string{
		"escaping symlink": {"app"},
		"missing source":   {"nothing"},
		"ignored source":   {"app/ignored.js"},
		"parent traversal": {"../app"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := writeTemplateContextArchive(io.Discard, LocalContext{Dir: dir, Paths: paths}); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func Test_TemplateSpec_LocalContextToUpload(t *testing.T) {
	base := NewTemplateSpec().FromContainerImage("node:22")
	local := LocalContext{Dir: "src", Ignore: []string{"*.log"}}
	selected := LocalContext{Dir: "src", Paths: []string{"dist"}}
	noCopy := NewTemplateSpec().FromDockerfile("FROM alpine\n# COPY . /app\nRUN echo ADD file /dest\n", DockerfileOptions{Context: "src"})
	splitCopy := NewTemplateSpec().FromDockerfile("FROM alpine\nCO\\\nPY real /tmp/real\n")
	withAdd := NewTemplateSpec().FromDockerfile("FROM alpine\n  aDd dist /app\n")
	copied := base.Copy("./app", "/app")
	for _, tt := range []struct {
		name    string
		spec    TemplateSpec
		want    LocalContext
		ok      bool
		wantErr error
	}{
		{name: "When_only_a_directory_is_set_then_should_skip_upload", spec: base.WithLocalContext(local)},
		{name: "When_paths_are_explicit_then_should_keep_them_without_copy_steps",
			spec: base.WithLocalContext(selected), want: selected, ok: true},
		{name: "When_copy_follows_a_local_context_then_should_use_only_copy_sources",
			spec: base.WithLocalContext(local).Copy("./app", "/app"),
			want: LocalContext{Dir: "src", Paths: []string{"./app"}, Ignore: local.Ignore}, ok: true},
		{name: "When_heredoc_contains_copy_then_should_skip_upload",
			spec: NewTemplateSpec().FromDockerfile("FROM alpine\nRUN <<EOF\nCOPY x /y\nEOF\n")},
		{name: "When_run_continues_with_add_then_should_skip_upload",
			spec: NewTemplateSpec().FromDockerfile("FROM alpine\nRUN echo \\\nADD x /y\n", DockerfileOptions{Context: "src"})},
		{name: "When_copy_keyword_spans_lines_then_should_use_the_current_directory",
			spec: splitCopy,
			want: LocalContext{Paths: []string{"."}, dockerfile: splitCopy.protoSpec().GetDockerfile()}, ok: true},
		{name: "When_Dockerfile_only_mentions_copy_and_add_then_should_skip_the_context_directory", spec: noCopy},
		{name: "When_Dockerfile_has_no_copy_then_should_skip_a_local_directory", spec: noCopy.WithLocalContext(local)},
		{name: "When_paths_are_explicit_then_should_keep_them_without_Dockerfile_copy",
			spec: noCopy.WithLocalContext(selected),
			want: LocalContext{Dir: "src", Paths: []string{"dist"}, dockerfile: noCopy.toProto().GetDockerfile()}, ok: true},
		{name: "When_Dockerfile_has_add_then_should_use_the_local_directory",
			spec: withAdd.WithLocalContext(local),
			want: LocalContext{Dir: "src", Paths: []string{"."}, Ignore: local.Ignore, dockerfile: withAdd.toProto().GetDockerfile()}, ok: true},
		{name: "When_Dockerfile_has_add_then_should_respect_explicit_paths",
			spec: withAdd.WithLocalContext(selected),
			want: LocalContext{Dir: "src", Paths: []string{"dist"}, dockerfile: withAdd.toProto().GetDockerfile()}, ok: true},
		{name: "When_git_is_set_then_should_skip_upload",
			spec: copied.WithGitContext(GitContext{Repo: "https://github.com/acme/app", Ref: "main"})},
		{name: "When_already_uploaded_then_should_skip_upload", spec: copied.WithUploadedContext(strings.Repeat("a", 64))},
		{name: "When_upload_digest_is_invalid_then_should_fail_validation_and_skip_local_upload",
			spec: copied.WithUploadedContext("nope"), wantErr: ErrTemplateSpecInvalid},
		{name: "When_no_paths_or_copies_then_should_skip_upload", spec: base},
		{name: "When_copy_has_no_context_then_should_use_the_current_directory",
			spec: copied, want: LocalContext{Paths: []string{"./app"}}, ok: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.ErrorIs(t, tt.spec.Validate(), tt.wantErr)
			got, ok := tt.spec.LocalContextToUpload()
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.ok, ok)
		})
	}
}

func Test_TemplateSpec_LocalContextToUpload_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		paths := rapid.SliceOfN(rapid.StringMatching("[a-z]{1,8}"), 0, 8).Draw(t, "paths")
		spec := NewTemplateSpec().WithLocalContext(LocalContext{Dir: "src"})
		for _, path := range paths {
			spec = spec.Copy(path, "/app")
		}
		got, ok := spec.LocalContextToUpload()
		assert.Equal(t, len(paths) > 0, ok)
		assert.Equal(t, append([]string(nil), paths...), got.Paths)
	})
}

type contextUploadHandler struct {
	controlHandler

	mu      sync.Mutex
	stored  map[string][]byte
	lookups []string
	pending []byte
	parts   int
	created []*sandboxv1.CreateTemplateRequest
	// rejectDockerfile refuses a begin that carries a Dockerfile, as the server does for one it cannot translate.
	rejectDockerfile bool
	begun            []*sandboxv1.BeginTemplateContextUploadRequest
}

func (h *contextUploadHandler) GetTemplateContext(_ context.Context, req *connect.Request[sandboxv1.GetTemplateContextRequest]) (*connect.Response[sandboxv1.GetTemplateContextResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lookups = append(h.lookups, req.Msg.GetWorkspaceId())
	if _, ok := h.stored[req.Msg.GetSha256()]; !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("missing"))
	}
	return connect.NewResponse(&sandboxv1.GetTemplateContextResponse{Context: &sandboxv1.TemplateContextArchive{Sha256: req.Msg.GetSha256()}}), nil
}

func (h *contextUploadHandler) BeginTemplateContextUpload(_ context.Context, req *connect.Request[sandboxv1.BeginTemplateContextUploadRequest]) (*connect.Response[sandboxv1.BeginTemplateContextUploadResponse], error) {
	h.begun = append(h.begun, req.Msg)
	if h.rejectDockerfile && req.Msg.GetDockerfile() != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("DOCKERFILE_INSTRUCTION_UNSUPPORTED: line 2: ONBUILD is not supported"))
	}
	h.pending = nil
	const partSize = 64
	return connect.NewResponse(&sandboxv1.BeginTemplateContextUploadResponse{
		UploadId: "upload-1", PartSizeBytes: partSize, PartCount: int32((req.Msg.GetSizeBytes() + partSize - 1) / partSize),
	}), nil
}

func (h *contextUploadHandler) UploadTemplateContextPart(_ context.Context, req *connect.Request[sandboxv1.UploadTemplateContextPartRequest]) (*connect.Response[sandboxv1.UploadTemplateContextPartResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.parts++
	h.pending = append(h.pending, req.Msg.GetData()...)
	return connect.NewResponse(&sandboxv1.UploadTemplateContextPartResponse{}), nil
}

func (h *contextUploadHandler) CompleteTemplateContextUpload(_ context.Context, req *connect.Request[sandboxv1.CompleteTemplateContextUploadRequest]) (*connect.Response[sandboxv1.CompleteTemplateContextUploadResponse], error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stored[req.Msg.GetSha256()] = h.pending
	return connect.NewResponse(&sandboxv1.CompleteTemplateContextUploadResponse{Context: &sandboxv1.TemplateContextArchive{
		Sha256: req.Msg.GetSha256(), SizeBytes: int64(len(h.pending)),
	}}), nil
}

func (h *contextUploadHandler) CreateTemplate(_ context.Context, req *connect.Request[sandboxv1.CreateTemplateRequest]) (*connect.Response[sandboxv1.CreateTemplateResponse], error) {
	h.created = append(h.created, req.Msg)
	return connect.NewResponse(&sandboxv1.CreateTemplateResponse{Template: &sandboxv1.Template{Id: "01900000-0000-7000-8000-000000000001"}}), nil
}

func TestCreateTemplateUploadsTheLocalContextOnce(t *testing.T) {
	handler := &contextUploadHandler{stored: map[string][]byte{}}
	mux := http.NewServeMux()
	route, svc := sandboxv1connect.NewSandboxServiceHandler(handler)
	mux.Handle(route, svc)
	server := httptest.NewUnstartedServer(mux)
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	client, err := New(WithAuthToken("tk_test_api_key"), WithBaseURL(server.URL), WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	dir := writeContextFiles(t, map[string]string{"app/index.js": strings.Repeat("console.log(1)\n", 50), "app/README.md": "hi"})
	spec := NewTemplateSpec().FromContainerImage("node:22").Copy("./app", "/app").WithLocalContext(LocalContext{Dir: dir})
	create := func() {
		t.Helper()
		if _, err := client.CreateTemplate(context.Background(), WithTemplateName("app"), WithTemplateSpec(spec)); err != nil {
			t.Fatalf("CreateTemplate: %v", err)
		}
	}
	create()
	firstUploadParts := handler.parts
	if firstUploadParts < 2 {
		t.Fatalf("expected a multi-part upload, got %d parts", firstUploadParts)
	}
	create()
	if len(handler.stored) != 1 || firstUploadParts != handler.parts {
		t.Fatalf("second create uploaded again: %d archives, %d parts", len(handler.stored), handler.parts)
	}
	var sums []string
	for _, req := range handler.created {
		sums = append(sums, req.GetBuilderSpec().GetContext().GetSource().GetUpload().GetSha256())
	}
	for sum, data := range handler.stored {
		if !reflect.DeepEqual(sums, []string{sum, sum}) {
			t.Fatalf("specs reference %v, uploaded %s", sums, sum)
		}
		if names := archiveNames(t, data); !sort.StringsAreSorted(names) || len(names) != 3 {
			t.Fatalf("uploaded entries %v", names)
		}
	}
}

func TestCreateTemplateChecksTheDockerfileBeforeUploadingItsContext(t *testing.T) {
	handler := &contextUploadHandler{stored: map[string][]byte{}, rejectDockerfile: true}
	mux := http.NewServeMux()
	route, svc := sandboxv1connect.NewSandboxServiceHandler(handler)
	mux.Handle(route, svc)
	server := httptest.NewUnstartedServer(mux)
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	client, err := New(WithAuthToken("tk_test_api_key"), WithBaseURL(server.URL), WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	dir := writeContextFiles(t, map[string]string{"Dockerfile": "FROM alpine\nONBUILD RUN true\nCOPY . /app\n", "app.js": "1"})
	spec := NewTemplateSpec().FromDockerfile(filepath.Join(dir, "Dockerfile"))
	_, err = client.CreateTemplate(context.Background(), WithTemplateName("app"), WithTemplateSpec(spec))
	if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("CreateTemplate error = %v, want the Dockerfile rejection", err)
	}
	if handler.parts != 0 || len(handler.created) != 0 {
		t.Fatalf("uploaded %d parts and created %d templates for a rejected Dockerfile", handler.parts, len(handler.created))
	}
	if len(handler.begun) != 1 || handler.begun[0].GetDockerfile().GetContent() != "FROM alpine\nONBUILD RUN true\nCOPY . /app\n" {
		t.Fatalf("begin requests = %v", handler.begun)
	}
}

func Test_TemplateSpec_WithUploadedContext(t *testing.T) {
	old, next := strings.Repeat("a", 64), strings.Repeat("b", 64)
	data := []byte(`{"context":{"source":{"upload":{"sha256":"` + old + `"}},"checkout":{"dest":"/src"},"ignore":["private"]}}`)
	spec, err := TemplateSpecFromJSON(data)
	require.NoError(t, err)
	for _, tt := range []struct {
		name string
		spec TemplateSpec
	}{
		{"When_replacing_a_digest_then_should_keep_checkout_and_ignore", spec},
		{"When_refreshing_a_directory_then_should_keep_checkout_and_ignore", spec.WithLocalContext(LocalContext{Dir: ".", Paths: []string{"data"}})},
	} {
		t.Run(tt.name, func(t *testing.T) {
			actual, err := tt.spec.WithUploadedContext(next).ToJSON()
			require.NoError(t, err)
			assert.JSONEq(t, strings.Replace(string(data), old, next, 1), string(actual))
			original, err := spec.ToJSON()
			require.NoError(t, err)
			assert.JSONEq(t, string(data), string(original))
		})
	}
}
