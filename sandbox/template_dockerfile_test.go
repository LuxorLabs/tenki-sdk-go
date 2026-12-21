package sandbox

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func Test_readDockerfile(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	link := filepath.Join(dir, "build", "Dockerfile")
	require.NoError(t, os.Mkdir(filepath.Dir(link), 0o700))
	require.NoError(t, os.Symlink(target, link))
	limit := strings.Repeat("é", maxDockerfileBytes/2)
	require.NoError(t, os.WriteFile(target, []byte(limit), 0o600))
	for _, tt := range []struct {
		name, path, want, wantDir string
	}{
		{"When_text_has_a_newline_then_should_use_it_inline", "FROM alpine\n", "FROM alpine\n", ""},
		{"When_missing_then_should_use_it_inline", "FROM alpine", "FROM alpine", ""},
		{"When_directory_then_should_use_it_inline", dir, dir, ""},
		{"When_symlink_to_file_at_limit_then_should_keep_link_directory", link, limit, filepath.Dir(link)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			content, dir, err := readDockerfile(tt.path)
			require.NoError(t, err)
			assert.Equal(t, tt.want, content)
			assert.Equal(t, tt.wantDir, dir)
		})
	}
}

func Test_readDockerfile_rejectedPaths(t *testing.T) {
	dir, err := os.MkdirTemp(".", "dockerfile-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	socket := filepath.Join(dir, "socket")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, listener.Close()) })
	large := filepath.Join(dir, "large")
	require.NoError(t, os.WriteFile(large, make([]byte, maxDockerfileBytes+1), 0o600))
	for _, tt := range []struct {
		name, path, wantErr string
	}{
		{"When_socket_then_should_reject_before_open", socket, "is not a regular file"},
		{"When_file_exceeds_limit_then_should_return_error", large, "is larger than 262144 bytes"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			content, dir, err := readDockerfile(tt.path)
			require.ErrorContains(t, err, tt.wantErr)
			assert.Empty(t, content)
			assert.Empty(t, dir)
		})
	}
}

func Test_readDockerfileContent(t *testing.T) {
	dir := t.TempDir()
	closed, err := os.CreateTemp(dir, "closed")
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	directory, err := os.Open(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, directory.Close()) })
	writeOnly, err := os.OpenFile(filepath.Join(dir, "write-only"), os.O_WRONLY|os.O_CREATE, 0o600)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writeOnly.Close()) })
	for _, tt := range []struct {
		name    string
		file    *os.File
		wantErr string
	}{
		{"When_stat_fails_then_should_return_error", closed, "read Dockerfile"},
		{"When_descriptor_is_a_directory_then_should_reject_before_read", directory, "is not a regular file"},
		{"When_read_fails_then_should_return_error", writeOnly, "read Dockerfile"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			content, err := readDockerfileContent(tt.file)
			require.ErrorContains(t, err, tt.wantErr)
			assert.Empty(t, content)
		})
	}
}

func Test_readDockerfileContent_stopsAtFirstExcessByte(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "growing")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	require.NoError(t, file.Truncate(maxDockerfileBytes+100))

	content, err := readDockerfileContent(file)
	require.ErrorContains(t, err, "is larger than 262144 bytes")
	assert.Empty(t, content)
	pos, err := file.Seek(0, io.SeekCurrent)
	require.NoError(t, err)
	assert.Equal(t, int64(maxDockerfileBytes+1), pos)
}

func TestFromDockerfilePath(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "Dockerfile")
	content := "FROM python:3.12-slim\nCOPY requirements.txt .\nRUN pip install -r requirements.txt\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	spec := NewTemplateSpec().FromDockerfile(path, DockerfileOptions{BuildArgs: map[string]string{"PY": "3.12"}})
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	p := spec.toProto()
	if p.Base != nil {
		t.Fatalf("base = %v, want unset: FROM decides it", p.Base)
	}
	if p.GetDockerfile().GetContent() != content || p.GetDockerfile().GetBuildArgs()["PY"] != "3.12" {
		t.Fatalf("dockerfile = %v", p.GetDockerfile())
	}
	local, ok := spec.LocalContextToUpload()
	if !ok || local.Dir != dir || len(local.Paths) != 1 || local.Paths[0] != "." {
		t.Fatalf("local context = %+v, %v; want the Dockerfile's directory", local, ok)
	}
}

func TestFromDockerfileContent(t *testing.T) {
	spec := NewTemplateSpec().FromDockerfile("FROM golang:1.23")
	if spec.toProto().GetDockerfile().GetContent() != "FROM golang:1.23" {
		t.Fatalf("content = %q", spec.toProto().GetDockerfile().GetContent())
	}
	if _, ok := spec.LocalContextToUpload(); ok {
		t.Fatal("a Dockerfile without COPY or ADD uploads no context")
	}

	withCopy := NewTemplateSpec().FromDockerfile("FROM node:22\nCOPY . /app\n", DockerfileOptions{Context: "./web"})
	local, ok := withCopy.LocalContextToUpload()
	if !ok || local.Dir != "./web" {
		t.Fatalf("local context = %+v, %v", local, ok)
	}
}

func TestFromDockerfileValidation(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "Dockerfile"), []byte("FROM alpine\n"), 0o000); err != nil {
		t.Fatal(err)
	}
	unreadable := NewTemplateSpec().FromDockerfile(filepath.Join(dir, "Dockerfile"))
	if os.Geteuid() != 0 && unreadable.Validate() == nil {
		t.Fatal("an unreadable Dockerfile must fail validation")
	}
}

func Test_validateTemplateSpecDockerfile(t *testing.T) {
	dockerfile := NewTemplateSpec().FromDockerfile("FROM alpine\n")
	withKey := func(key string) TemplateSpec {
		return NewTemplateSpec().FromDockerfile("FROM alpine\n", DockerfileOptions{BuildArgs: map[string]string{key: "x"}})
	}
	conflict := func(field, message string) error {
		return &TemplateSpecValidationError{Violations: []TemplateSpecViolation{{Field: field, Rule: "dockerfile_conflict", Message: message}}}
	}
	steps := conflict("steps", "steps cannot be combined with a Dockerfile: its RUN, COPY and ADD instructions are the steps")
	invalidKey := func(key string) error {
		return &TemplateSpecValidationError{Violations: []TemplateSpecViolation{{
			Field:   "dockerfile.buildArgs",
			Rule:    "key",
			Message: fmt.Sprintf("build arg %q must match [A-Za-z_][A-Za-z0-9_]* and be at most 128 characters", key),
		}}}
	}
	tooLong := strings.Repeat("A", 129)
	oversized := filepath.Join(t.TempDir(), "Dockerfile")
	require.NoError(t, os.WriteFile(oversized, []byte("FROM alpine"), 0o600))
	require.NoError(t, os.Truncate(oversized, maxDockerfileBytes+1))
	unreadable := NewTemplateSpec().FromDockerfile(oversized).User("app")
	readFailure := &TemplateSpecValidationError{Violations: []TemplateSpecViolation{
		{Field: "dockerfile", Rule: "readable", Message: fmt.Sprintf("sandbox: Dockerfile %s is larger than %d bytes", oversized, maxDockerfileBytes)},
		{Field: "dockerfile.content", Rule: "required", Message: "Dockerfile content cannot be empty"},
	}}
	for _, tt := range []struct {
		name    string
		spec    TemplateSpec
		wantErr error
		want    error
	}{
		{"When_a_build_option_follows_a_read_failure_then_should_keep_the_error", unreadable, ErrTemplateSpecInvalid, readFailure},
		{"When_run_precedes_Dockerfile_then_should_return_error", NewTemplateSpec().Run("true").FromDockerfile("FROM alpine\n"), ErrTemplateSpecInvalid, steps},
		{"When_copy_follows_Dockerfile_then_should_return_error", dockerfile.Copy("src", "/app"), ErrTemplateSpecInvalid, steps},
		{"When_workdir_precedes_Dockerfile_then_should_return_error", NewTemplateSpec().Workdir("/app").FromDockerfile("FROM alpine\n"),
			ErrTemplateSpecInvalid, conflict("workdir", "workdir cannot be combined with a Dockerfile: use WORKDIR")},
		{"When_Git_follows_Dockerfile_then_should_return_error", dockerfile.WithGitContext(GitContext{Repo: "https://example.com/repo", Ref: "main"}),
			ErrTemplateSpecInvalid, conflict("context.source.git", "a Dockerfile reads an uploaded build context, not a Git context")},
		{"When_key_has_128_characters_then_should_succeed", withKey("_" + strings.Repeat("1", 127)), nil, nil},
		{"When_key_has_129_characters_then_should_return_error", withKey(tooLong), ErrTemplateSpecInvalid, invalidKey(tooLong)},
		{"When_key_has_a_hyphen_then_should_return_error", withKey("bad-key"), ErrTemplateSpecInvalid, invalidKey("bad-key")},
		{"When_key_ends_with_a_newline_then_should_return_error", withKey("ARG\n"), ErrTemplateSpecInvalid, invalidKey("ARG\n")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.spec.Validate()
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.want, err)
		})
	}
}

func Test_TemplateSpec_FromDockerfile(t *testing.T) {
	const content = "FROM alpine\nCOPY . /app\nCMD echo default\n"
	configure := func(spec TemplateSpec) TemplateSpec {
		return spec.User("app").BuildEnv(map[string]string{"MODE": "prod"}).Start("serve", StartOptions{Workdir: "/app"})
	}
	uploaded := strings.Repeat("a", 64)
	spec := configure(NewTemplateSpec()).FromDockerfile(content).WithUploadedContext(uploaded)
	want := configure(NewTemplateSpec().FromDockerfile(content).WithUploadedContext(uploaded))
	stored := spec.FromContainerImage("docker.io/library/alpine:latest").StartFromImage()
	for _, tt := range []struct {
		name string
		spec TemplateSpec
		want TemplateSpec
	}{
		{"When_configured_before_Dockerfile_then_should_keep_configuration", spec, want},
		{"When_stored_with_derived_base_and_runtime_then_should_round_trip", stored, stored},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data, err := tt.spec.ToJSON()
			require.NoError(t, err)
			again, err := TemplateSpecFromJSON(data)
			require.NoError(t, err)
			require.NoError(t, again.Validate())
			assert.Equal(t, tt.want.toProto(), again.toProto())
		})
	}
}

func TestFromDockerfileCredential(t *testing.T) {
	credential := RegistryCredential{ID: "0195f137-9a14-7a0b-b829-4e6ff55e2fc5"}
	for _, tt := range []struct {
		name string
		id   string
	}{
		{"When_given_a_registry_credential_id_then_should_keep_it", credential.ID},
		{"When_the_id_has_whitespace_then_should_trim_it", " " + credential.ID + " "},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := NewTemplateSpec().FromDockerfile("FROM ghcr.io/acme/base:1\n", DockerfileOptions{Credential: tt.id})
			assert.Equal(t, credential.ID, spec.toProto().GetDockerfile().GetCredentialId())
			data, err := spec.ToJSON()
			require.NoError(t, err)
			again, err := TemplateSpecFromJSON(data)
			require.NoError(t, err)
			assert.Equal(t, spec.toProto(), again.toProto())
		})
	}
}

func Test_dockerfileReadsContext(t *testing.T) {
	for _, tt := range []struct {
		name    string
		content string
		want    bool
	}{
		{"When_a_shell_heredoc_contains_copy_then_should_skip_context",
			"FROM alpine\nRUN cat > /etc/motd <<EOF\nCOPY private /app\nEOF\n", false},
		{"When_a_flagged_heredoc_contains_add_then_should_skip_context",
			"FROM alpine\nRUN --mount=type=cache <<EOF\nADD . /app\nEOF\n", false},
		{"When_a_quoted_heredoc_uses_a_descriptor_then_should_skip_context",
			"FROM alpine\nRUN cat 3<<-\"EOF\"\nCOPY private /app\n\tEOF\n", false},
		{"When_a_heredoc_feeds_a_pipeline_then_should_skip_context",
			"FROM alpine\nRUN cat <<'EOF' | sh\nADD x /app\nEOF\n", false},
		{"When_a_quoted_argument_contains_a_marker_then_should_read_copy",
			"FROM alpine\nRUN echo \"literal <<EOF\"\nCOPY src /app\n", true},
		{"When_a_shift_appears_in_arithmetic_then_should_read_add",
			"FROM alpine\nRUN echo $((1<<2))\nADD x /app\n", true},
		{"When_an_escaped_marker_precedes_copy_then_should_read_context",
			"FROM alpine\nRUN echo \\<<END\nCOPY x /app\n", true},
		{"When_heredoc_contains_copy_then_should_skip_context",
			"FROM alpine\nRUN <<EOF\nCOPY x /y\nEOF\n", false},
		{"When_run_continues_with_add_then_should_skip_context",
			"FROM alpine\nRUN echo \\\nADD x /y\n", false},
		{"When_comments_interrupt_a_continuation_then_should_skip_context",
			"FROM alpine\nRUN echo \\  \r\n # ignore\r\n\r\n  COPY x /y\n", false},
		{"When_heredoc_contains_nested_script_then_should_skip_context",
			"FROM alpine\nRUN <<-'OUT'\ncat <<INNER\nADD x /y\nINNER\n\tCOPY x /y\n\tOUT\n", false},
		{"When_marker_is_continued_then_should_skip_context",
			"FROM alpine\nRUN \\\n  <<\"X\"\r\nADD x /y\r\nX\n", false},
		{"When_escape_is_backtick_then_should_skip_context",
			"# syntax=docker/dockerfile:1\n# EsCaPe = `\nFROM alpine\nRUN echo `\nADD x /y\n", false},
		{"When_escape_comment_is_too_late_then_should_skip_context",
			"# note\n# escape=`\nFROM alpine\nRUN echo \\\nCOPY x /y\n", false},
		{"When_heredoc_uses_end_of_options_then_should_skip_context",
			"FROM alpine\nRUN -- <<EOF\nCOPY x /y\nEOF\n", false},
		{"When_quoted_delimiter_contains_unicode_space_then_should_skip_context",
			"FROM alpine\nRUN --'' <<'E\u2000F'\nCOPY x /y\nE\u2000F\n", false},
		{"When_run_contains_unicode_space_then_should_skip_context",
			"FROM alpine\n\u0085RUN \u2000<<EOF\nADD x /y\nEOF\n", false},
		{"When_continued_run_precedes_add_then_should_request_context",
			"FROM alpine\nRUN echo \\\n  \\\n COPY x /y\nADD real /tmp/real\n", true},
		{"When_heredoc_contains_a_false_terminator_then_should_skip_context",
			"FROM alpine\nRUN <<OUT\n  OUT\nCOPY x /y\nOUT\n", false},
		{"When_heredoc_contains_a_second_marker_then_should_skip_context",
			"FROM alpine\nRUN <<OUT\nRUN <<INNER\nINNER\nCOPY x /y\nOUT\n", false},
		{"When_copy_continuation_reaches_eof_then_should_request_context",
			"FROM alpine\nCOPY src /dst \\\n", true},
		{"When_run_continuation_reaches_eof_then_should_skip_context",
			"FROM alpine\nRUN echo \\\nADD x /y \\\n", false},
		{"When_escape_joins_add_to_its_arguments_then_should_request_context",
			"# escape=`\nFROM alpine\nADD`\n src /dest\n", true},
		{"When_env_continues_with_copy_then_should_skip_context",
			"FROM alpine\nENV FOO=abc\\\nCOPY file /dest\n", false},
		{"When_command_is_not_copy_then_should_skip_context",
			"FROM alpine\n # ADD x /y\nRUN echo COPY x /y\n", false},
		{"When_copy_follows_heredoc_then_should_request_context",
			"FROM alpine\nRUN <<-EOF\n# comment\n\tEOF\n  cOpY\t--chmod=755 x /y\n", true},
		{"When_add_follows_literal_marker_then_should_request_context",
			"FROM alpine\nRUN echo '<<EOF'\nADD x /y\n", true},
		{"When_instruction_is_split_then_should_request_context",
			"FROM alpine\nCO\\\nPY [\"x\", \"/y\"]\n", true},
		{"When_copy_source_is_continued_then_should_request_context",
			"FROM alpine\nCOPY \\\n # comment\n x /y\n", true},
		{"When_escape_is_doubled_then_should_request_context",
			"FROM alpine\nRUN echo \\\\\nADD x /y\n", true},
		{"When_backslash_is_literal_then_should_request_context",
			"\ufeff# escape=`\nFROM alpine\nRUN echo \\\nCOPY x /y\n", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, dockerfileReadsContext(tt.content))
		})
	}
}

func Test_dockerfileReadsContext_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		delim := rapid.StringMatching("[A-Z]{1,10}").Draw(t, "delimiter")
		cmd := rapid.SampledFrom([]string{"COPY", "ADD", "copy", "add"}).Draw(t, "command") + " x /y\n"
		script := "FROM alpine\nRUN <<'" + delim + "'\n" + cmd + delim + "\n"
		assert.False(t, dockerfileReadsContext(script))
		assert.False(t, dockerfileReadsContext("FROM alpine\nRUN cat <<"+delim+"\n"+cmd+delim+"\n"))
		assert.True(t, dockerfileReadsContext(script+cmd))
	})
}

func Fuzz_dockerfileReadsContext(f *testing.F) {
	f.Add("COPY x /y")
	f.Add("RUN echo \\\nADD x /y")
	f.Fuzz(func(t *testing.T, body string) {
		if strings.Contains(body, "END") {
			return
		}
		assert.False(t, dockerfileReadsContext("FROM alpine\nRUN <<END\n"+body+"\nEND\n"))
		assert.False(t, dockerfileReadsContext("FROM alpine\nRUN cat <<END\n"+body+"\nEND\n"))
	})
}
