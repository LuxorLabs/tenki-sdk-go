package sandbox

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"
)

// Coverage for git operation failure classification (retryable vs terminal).

func TestMapError_TypedMappings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want error
	}{
		{
			name: "port limit exceeded",
			err:  connect.NewError(connect.CodeResourceExhausted, errors.New("maximum exposed ports reached")),
			want: ErrPortLimitExceeded,
		},
		{
			name: "inbound disabled",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("inbound access is disabled for session")),
			want: ErrInboundDisabled,
		},
		{
			name: "ssh unavailable",
			err:  connect.NewError(connect.CodeUnavailable, errors.New("failed to open ssh tunnel")),
			want: ErrSSHUnavailable,
		},
		{
			name: "rate limited",
			err:  connect.NewError(connect.CodeResourceExhausted, errors.New("api key rate limit exceeded")),
			want: ErrRateLimited,
		},
		{
			name: "not found registry image before snapshot",
			err:  connect.NewError(connect.CodeNotFound, errors.New("registry image for snapshot abc not found")),
			want: ErrRegistryImageNotFound,
		},
		{
			name: "not found file path naming a volume",
			err:  connect.NewError(connect.CodeNotFound, errors.New("open /mnt/volume/a.txt: no such file or directory")),
			want: ErrFileNotFound,
		},
		{
			name: "not found file path naming a snapshot",
			err:  connect.NewError(connect.CodeNotFound, errors.New("stat /data/snapshot/x: no such file or directory")),
			want: ErrFileNotFound,
		},
		{
			name: "not found snapshot for session",
			err:  connect.NewError(connect.CodeNotFound, errors.New("snapshot not found for session abc")),
			want: ErrSessionNotFound,
		},
		{
			name: "not found volume for session",
			err:  connect.NewError(connect.CodeNotFound, errors.New("volume not found for session abc")),
			want: ErrSessionNotFound,
		},
		{
			name: "not found volume for snapshot",
			err:  connect.NewError(connect.CodeNotFound, errors.New("volume for snapshot abc not found")),
			want: ErrSnapshotNotFound,
		},
		{
			name: "not found template build before template",
			err:  connect.NewError(connect.CodeNotFound, errors.New("template build 0193 not found")),
			want: ErrTemplateBuildNotFound,
		},
		{
			name: "not found template",
			err:  connect.NewError(connect.CodeNotFound, errors.New("template base not found")),
			want: ErrTemplateNotFound,
		},
		{
			name: "not found empty message",
			err:  connect.NewError(connect.CodeNotFound, errors.New("")),
			want: ErrSessionNotFound,
		},
		{
			name: "not found artifact",
			err:  connect.NewError(connect.CodeNotFound, errors.New("artifact expired")),
			want: ErrSessionExpired,
		},
		{
			name: "volume limit",
			err:  connect.NewError(connect.CodeResourceExhausted, errors.New("volume limit reached for workspace")),
			want: ErrVolumeLimitExceeded,
		},
		{
			name: "capacity unavailable",
			err:  connect.NewError(connect.CodeResourceExhausted, errors.New("no capacity in region")),
			want: ErrCapacityUnavailable,
		},
		{
			name: "quota exceeded",
			err:  connect.NewError(connect.CodeResourceExhausted, errors.New("workspace quota exceeded")),
			want: ErrQuotaExceeded,
		},
		{
			name: "snapshot not durable",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("snapshot not yet durable")),
			want: ErrSnapshotNotDurable,
		},
		{
			name: "template build in progress before terminated",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("template build already in progress; session terminated")),
			want: ErrTemplateBuildInProgress,
		},
		{
			name: "When_a_session_terminates_during_git_then_should_report_termination",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("git clone failed (exit_code=128); TLS session terminated Permission denied")),
			want: ErrSessionTerminated,
		},
		{
			name: "ssh failed precondition",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("ssh is not enabled for this sandbox")),
			want: ErrSSHUnavailable,
		},
		{
			name: "invalid state",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("sandbox is not ready")),
			want: ErrInvalidState,
		},
		{
			name: "template not found",
			err:  connect.NewError(connect.CodeNotFound, errors.New("template not found")),
			want: ErrTemplateNotFound,
		},
		{
			name: "registry image not found",
			err:  connect.NewError(connect.CodeNotFound, errors.New("registry image version not found")),
			want: ErrRegistryImageNotFound,
		},
		{
			name: "storage connection not found",
			err:  connect.NewError(connect.CodeNotFound, errors.New("storage connection not found")),
			want: ErrStorageConnectionNotFound,
		},
		{
			name: "registry credential not found",
			err:  connect.NewError(connect.CodeNotFound, errors.New("registry credential not found")),
			want: ErrRegistryCredentialNotFound,
		},
		{
			name: "AWS role registry credentials unavailable",
			err: connect.NewError(connect.CodeFailedPrecondition,
				errors.New("AWS role registry credentials are not available; use AWS access keys instead")),
			want: ErrRegistryCredentialRoleUnavailable,
		},
		{
			name: "storage mount not found",
			err:  connect.NewError(connect.CodeNotFound, errors.New("storage mount not found")),
			want: ErrStorageMountNotFound,
		},
		{
			// The engine's message when the caller's own detach lands while the attach is still mounting.
			name: "storage mount attach cancelled by a detach",
			err:  connect.NewError(connect.CodeAborted, errors.New("storage mount attach was cancelled by a detach")),
			want: ErrStorageMountAttachCancelled,
		},
		{
			// The engine's message for a create or attach naming a disabled connection.
			name: "storage connection disabled by Tenki",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New(`storage connection "Build cache" was disabled by Tenki; contact support`)),
			want: ErrStorageConnectionDisabled,
		},
		{
			name: "storage connection disabled by Luxor",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New(`storage connection "Build cache" was disabled by Luxor; contact support`)),
			want: ErrStorageConnectionDisabled,
		},
		{
			name: "session not found",
			err:  connect.NewError(connect.CodeNotFound, errors.New("session not found")),
			want: ErrSessionNotFound,
		},
		{
			name: "template build already in progress",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("template build already in progress")),
			want: ErrTemplateBuildInProgress,
		},
		{
			name: "snapshot not yet durable",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("snapshot not yet durable on a reachable host")),
			want: ErrSnapshotNotDurable,
		},
		{
			name: "resume did not land",
			err:  connect.NewError(connect.CodeAborted, errors.New("resume failed, session is PAUSED: restore timed out")),
			want: ErrResumeFailed,
		},
		{
			name: "session metrics not configured",
			err:  connect.NewError(connect.CodeFailedPrecondition, errors.New("sandbox session metrics are not configured")),
			want: ErrInvalidState,
		},
		{
			name: "invalid argument",
			err:  connect.NewError(connect.CodeInvalidArgument, errors.New("name must be at most 63 characters")),
			want: ErrInvalidArgument,
		},
		{
			name: "unavailable",
			err:  connect.NewError(connect.CodeUnavailable, errors.New("paused source is still being torn down, retry shortly")),
			want: ErrUnavailable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mapped := mapError(tc.err)
			if !errors.Is(mapped, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, mapped)
			}
		})
	}
}

func TestMapError_UnavailableIsRetryableAndKeepsConnectCode(t *testing.T) {
	t.Parallel()

	mapped := mapError(connect.NewError(connect.CodeUnavailable, errors.New("paused source is still being torn down, retry shortly")))
	var unavailable *UnavailableError
	if !errors.As(mapped, &unavailable) || !unavailable.IsRetryable() {
		t.Fatalf("mapped = %#v, want retryable *UnavailableError", mapped)
	}
	if connect.CodeOf(mapped) != connect.CodeUnavailable {
		t.Fatalf("connect code = %v, want unavailable", connect.CodeOf(mapped))
	}
	if errors.Is(mapped, ErrSSHUnavailable) {
		t.Fatal("generic unavailable must not map to ErrSSHUnavailable")
	}
	ssh := mapError(connect.NewError(connect.CodeUnavailable, errors.New("failed to open ssh tunnel")))
	if errors.Is(ssh, ErrUnavailable) {
		t.Fatalf("ssh unavailable = %v, want only ErrSSHUnavailable", ssh)
	}
}

func Test_mapTemplateSpecError(t *testing.T) {
	tests := []struct {
		name   string
		roots  []string
		number int32
		want   *TemplateSpecValidationError
	}{
		{name: "When_path_is_absent_then_should_keep_invalid_argument", roots: []string{""}},
		{
			name:  "When_spec_paths_are_relative_then_should_keep_all_violations",
			roots: []string{"base", "container_image", "runtime"},
			want: &TemplateSpecValidationError{Violations: []TemplateSpecViolation{
				{Field: "base"}, {Field: "containerImage"}, {Field: "runtime"},
			}},
		},
		{name: "When_resources_are_legacy_then_should_keep_invalid_argument", roots: []string{"resources"}, number: 7},
		{
			name:  "When_resources_belong_to_spec_then_should_return_spec_error",
			roots: []string{"resources"}, number: 8,
			want: &TemplateSpecValidationError{Violations: []TemplateSpecViolation{{Field: "resources"}}},
		},
		{name: "When_name_is_invalid_then_should_keep_invalid_argument", roots: []string{"name"}},
		{name: "When_tags_are_invalid_then_should_keep_invalid_argument", roots: []string{"tags"}},
		{name: "When_workspace_is_invalid_then_should_keep_invalid_argument", roots: []string{"workspace_id"}},
		{name: "When_parent_is_invalid_then_should_keep_invalid_argument", roots: []string{"parent_template_id"}},
		{name: "When_build_env_is_invalid_then_should_keep_invalid_argument", roots: []string{"build_env"}},
		{name: "When_base_image_id_is_invalid_then_should_keep_invalid_argument", roots: []string{"base_image_id"}},
		{name: "When_details_mix_spec_and_tags_then_should_keep_invalid_argument", roots: []string{"builder_spec", "tags"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rpcErr := connect.NewError(connect.CodeInvalidArgument, errors.New("validation failed"))
			for _, root := range tt.roots {
				violation := &validate.Violation{}
				if root != "" {
					violation.Field = &validate.FieldPath{Elements: []*validate.FieldPathElement{
						{FieldName: proto.String(root), FieldNumber: proto.Int32(tt.number)},
					}}
				}
				detail, err := connect.NewErrorDetail(&validate.Violations{Violations: []*validate.Violation{violation}})
				if err != nil {
					t.Fatal(err)
				}
				rpcErr.AddDetail(detail)
			}
			err := mapTemplateSpecError(rpcErr)
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("expected ErrInvalidArgument, got %v", err)
			}
			wantSpec := tt.want != nil
			if errors.Is(err, ErrTemplateSpecInvalid) != wantSpec {
				t.Fatalf("unexpected error chain for %v", err)
			}
			var got *TemplateSpecValidationError
			if errors.As(err, &got) != wantSpec || !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("spec error = %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestMapError_InvalidArgumentKeepsSpecificMappings(t *testing.T) {
	t.Parallel()

	mapped := mapError(connect.NewError(connect.CodeInvalidArgument, errors.New("bad request")))
	if !errors.Is(mapped, ErrInvalidArgument) || connect.CodeOf(mapped) != connect.CodeInvalidArgument {
		t.Fatalf("mapped = %v, want ErrInvalidArgument wrapping the connect error", mapped)
	}
	edge := mapError(connect.NewError(connect.CodeUnimplemented, errors.New("HTTP status 404 Not Found")))
	if !IsDataPlaneNotReady(edge) || errors.Is(edge, ErrInvalidArgument) {
		t.Fatalf("edge 404 = %v, want DataPlaneNotReadyError", edge)
	}
}

func TestMapError_TextDoesNotRepeatConnectCode(t *testing.T) {
	t.Parallel()

	raw := connect.NewError(connect.CodeInvalidArgument,
		errors.New("tags[0]: must be at most 32 characters [string.max_len]"))
	mapped := mapError(raw)
	if got, want := mapped.Error(), "sandbox: invalid argument: tags[0]: must be at most 32 characters [string.max_len]"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	var connectErr *connect.Error
	if !errors.Is(mapped, ErrInvalidArgument) || !errors.As(mapped, &connectErr) || connectErr != raw {
		t.Fatalf("mapped = %v, want ErrInvalidArgument wrapping the connect error", mapped)
	}

	if got, want := mapError(connect.NewError(connect.CodeUnauthenticated, nil)).Error(), "sandbox: unauthorized"; got != want {
		t.Fatalf("empty message Error() = %q, want %q", got, want)
	}
	if got, want := mapError(connect.NewError(connect.CodeUnauthenticated, errors.New("sandbox: unauthorized"))).Error(), "sandbox: unauthorized"; got != want {
		t.Fatalf("sentinel message Error() = %q, want %q", got, want)
	}
}

func TestMapError_InvalidArgumentProtocolErrorStaysTransport(t *testing.T) {
	t.Parallel()

	raw := connect.NewError(connect.CodeInvalidArgument, errors.New("protocol error: incomplete envelope: unexpected EOF"))
	if mapped := mapError(raw); mapped != error(raw) || errors.Is(mapped, ErrInvalidArgument) {
		t.Fatalf("mapped = %v, want the raw connect error unchanged", mapped)
	}
}

func TestMapError_OtherAbortedErrorsStayUntyped(t *testing.T) {
	t.Parallel()
	err := connect.NewError(connect.CodeAborted, errors.New("read ECONNRESET"))
	mapped := mapError(err)
	if errors.Is(mapped, ErrStorageMountAttachCancelled) || connect.CodeOf(mapped) != connect.CodeAborted {
		t.Fatalf("expected the untyped Aborted error, got %v", mapped)
	}
}

func TestMapError_GitOperationFailed(t *testing.T) {
	t.Parallel()

	type gitCase struct {
		name          string
		message       string
		wantRetryable bool
		wantStderr    string
	}
	tests := []gitCase{
		{
			name:          "transient egress reset is retryable",
			message:       "git clone failed (exit_code=128); check the repository, ref and access token: fatal: unable to access 'https://github.com/x/y': Recv failure: Connection reset by peer",
			wantRetryable: true,
			wantStderr:    "fatal: unable to access 'https://github.com/x/y': Recv failure: Connection reset by peer",
		},
		{
			name:          "auth failure is terminal",
			message:       "git fetch PR failed (exit_code=128); check the repository, ref and access token: fatal: Authentication failed for 'https://github.com/x/y'",
			wantRetryable: false,
			wantStderr:    "fatal: Authentication failed for 'https://github.com/x/y'",
		},
		{
			name:          "repository not found is terminal",
			message:       "git clone failed (exit_code=128); check the repository, ref and access token: fatal: repository 'https://github.com/x/y' not found",
			wantRetryable: false,
			wantStderr:    "fatal: repository 'https://github.com/x/y' not found",
		},
		{
			name:          "terminal fetch-pack data corruption is not retryable",
			message:       "git fetch PR failed (exit_code=128); check the repository, ref and access token: fatal: fetch-pack: invalid index-pack output",
			wantRetryable: false,
			wantStderr:    "fatal: fetch-pack: invalid index-pack output",
		},
		{
			name:          "ambiguous git failure fails closed",
			message:       "git clone failed (exit_code=128); check the repository, ref and access token: something unexpected",
			wantRetryable: false,
			wantStderr:    "something unexpected",
		},
	}

	for _, tt := range loadParityVectors(t).GitFailures {
		tests = append(tests, gitCase{tt.Stderr, "git clone failed (exit_code=128); check the repository, ref and access token: " + tt.Stderr, tt.Retryable, tt.Stderr})
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mapped := mapError(connect.NewError(connect.CodeFailedPrecondition, errors.New(tc.message)))
			var gitErr *GitOperationFailedError
			if !errors.As(mapped, &gitErr) {
				t.Fatalf("expected *GitOperationFailedError, got %T (%v)", mapped, mapped)
			}
			if gitErr.IsRetryable() != tc.wantRetryable {
				t.Fatalf("retryable: got %v, want %v", gitErr.IsRetryable(), tc.wantRetryable)
			}
			if gitErr.ExitCode == nil || *gitErr.ExitCode != 128 {
				t.Fatalf("exit code: got %v, want 128", gitErr.ExitCode)
			}
			// Stderr must be just the git output, not the engine wrapper prefix.
			if gitErr.Stderr != tc.wantStderr {
				t.Fatalf("stderr: got %q, want %q", gitErr.Stderr, tc.wantStderr)
			}
			// Must not collapse into the un-actionable ErrInvalidState.
			if errors.Is(mapped, ErrInvalidState) {
				t.Fatalf("git failure must not map to ErrInvalidState")
			}
		})
	}
}

func Test_mapError_Properties(t *testing.T) {
	t.Run("When_status_denies_access_then_should_ignore_git_hints", rapid.MakeCheck(func(t *rapid.T) {
		tt := rapid.SampledFrom([]struct {
			code connect.Code
			want error
		}{{connect.CodeUnauthenticated, ErrUnauthorized}, {connect.CodePermissionDenied, ErrPermissionDenied}}).Draw(t, "status")
		msg := "git clone failed (exit_code=128); HTTP 503 " + rapid.StringMatching("[a-zA-Z0-9 ]{0,60}").Draw(t, "detail")
		err := mapError(connect.NewError(tt.code, errors.New(msg)))
		if !errors.Is(err, tt.want) || connect.CodeOf(err) != tt.code {
			t.Fatalf("status %v mapped to %v", tt.code, err)
		}
	}))
	t.Run("When_git_reports_both_kinds_of_failure_then_should_fail_closed", rapid.MakeCheck(func(t *rapid.T) {
		transient := rapid.SampledFrom([]string{"TLS", "HTTP 503", "early EOF"}).Draw(t, "transient")
		terminal := rapid.SampledFrom([]string{"Authentication failed", "Permission denied", "Repository not found"}).Draw(t, "terminal")
		msg := "git clone failed (exit_code=128); " + transient + " " + rapid.StringMatching("[0-9a-f]{7,40}").Draw(t, "ref") + " " + terminal
		err := mapError(connect.NewError(connect.CodeFailedPrecondition, errors.New(msg)))
		var git *GitOperationFailedError
		if !errors.As(err, &git) || git.Retryable {
			t.Fatalf("expected terminal git error: %v", err)
		}
	}))
}

func Fuzz_mapError(f *testing.F) {
	f.Add("git clone failed (exit_code=128): TLS")
	f.Add("file too large for ReadFile: size_bytes=20 max_bytes=10")
	f.Fuzz(func(t *testing.T, msg string) {
		for _, code := range []connect.Code{connect.CodeFailedPrecondition, connect.CodeResourceExhausted} {
			err := mapError(connect.NewError(code, errors.New(msg)))
			if err == nil {
				t.Fatal("lost RPC error")
			}
		}
	})
}

// Node-agent wire text for a refused unary ReadFile; the TypeScript and Python SDK tests use the same string.
const fileTooLargeWireText = "file too large for ReadFile: size_bytes=1100000000 max_bytes=33554432; use ReadFileStream"

func TestMapError_FileTooLarge(t *testing.T) {
	t.Parallel()

	mapped := mapError(connect.NewError(connect.CodeResourceExhausted, errors.New(fileTooLargeWireText)))

	if !errors.Is(mapped, ErrFileTooLarge) {
		t.Fatalf("expected ErrFileTooLarge, got %v", mapped)
	}
	var tooLarge *FileTooLargeError
	if !errors.As(mapped, &tooLarge) {
		t.Fatalf("expected *FileTooLargeError, got %T", mapped)
	}
	if tooLarge.SizeBytes != 1100000000 || tooLarge.MaxBytes != 33554432 {
		t.Fatalf("sizes = %d/%d, want 1100000000/33554432", tooLarge.SizeBytes, tooLarge.MaxBytes)
	}
	if tooLarge.Operation != "ReadFile" {
		t.Fatalf("operation = %q, want ReadFile", tooLarge.Operation)
	}
	if errors.Is(mapped, ErrQuotaExceeded) {
		t.Fatal("a refused read is not a quota error")
	}
}

func TestMapError_FileTooLargeForWrite(t *testing.T) {
	t.Parallel()

	mapped := mapError(connect.NewError(connect.CodeResourceExhausted,
		errors.New("file too large for WriteFile: size_bytes=94371840 max_bytes=33554432; use WriteFileStream")))

	var tooLarge *FileTooLargeError
	if !errors.As(mapped, &tooLarge) || tooLarge.Operation != "WriteFile" || tooLarge.SizeBytes != 94371840 {
		t.Fatalf("got %#v", mapped)
	}
}

func TestMapError_FileTooLargeWithOverlongNumberStaysUntyped(t *testing.T) {
	t.Parallel()

	mapped := mapError(connect.NewError(connect.CodeResourceExhausted,
		errors.New("file too large for ReadFile: size_bytes=12345678901234567890 max_bytes=33554432; use ReadFileStream")))

	if errors.Is(mapped, ErrFileTooLarge) {
		t.Fatalf("an unparseable size must not produce a typed error, got %v", mapped)
	}
}

func TestMapError_ResourceExhaustedWithoutFileSizeStaysQuota(t *testing.T) {
	t.Parallel()

	mapped := mapError(connect.NewError(connect.CodeResourceExhausted, errors.New("workspace quota exceeded")))

	if !errors.Is(mapped, ErrQuotaExceeded) || errors.Is(mapped, ErrFileTooLarge) {
		t.Fatalf("expected ErrQuotaExceeded only, got %v", mapped)
	}
}

// Node-agent wire text for Stat on a guest agent that predates the fs primitives; the TypeScript and Python SDK tests use the same string.
const legacyGuestStatWireText = "guest_error: unknown request type: *sandboxv1.GuestRequest_Stat"

func TestMapError_LegacyGuestIsCapabilityUnavailable(t *testing.T) {
	t.Parallel()

	for _, code := range []connect.Code{connect.CodeUnimplemented, connect.CodeInternal} {
		mapped := mapError(connect.NewError(code, errors.New(legacyGuestStatWireText)))

		var unavailable *CapabilityUnavailableError
		if !errors.As(mapped, &unavailable) || !IsCapabilityUnavailable(mapped) {
			t.Fatalf("code %v: expected *CapabilityUnavailableError, got %T %v", code, mapped, mapped)
		}
		if unavailable.Primitive != "Stat" {
			t.Fatalf("code %v: primitive = %q, want Stat", code, unavailable.Primitive)
		}
		if connect.CodeOf(mapped) != code {
			t.Fatalf("code %v: the connect error must stay reachable, CodeOf = %v", code, connect.CodeOf(mapped))
		}
	}
}

func TestMapError_FileErrorIsNotCapabilityUnavailable(t *testing.T) {
	t.Parallel()

	mapped := mapError(connect.NewError(connect.CodeInternal, errors.New("guest_error: read /home/tenki/f: input/output error")))

	if IsCapabilityUnavailable(mapped) {
		t.Fatalf("a guest I/O error must not read as a missing capability, got %v", mapped)
	}
}

func TestStatOnLegacyGuestIsCapabilityUnavailable(t *testing.T) {
	t.Parallel()
	dataPlane := &readinessDataPlaneHandler{
		statErr: connect.NewError(connect.CodeUnimplemented, errors.New(legacyGuestStatWireText)),
	}
	client, _ := newReadinessHarness(t, &readinessEngineHandler{}, dataPlane, WithDataPlaneReadyTimeout(time.Second))
	session := &Session{client: client, ID: "session-1"}

	_, err := session.Stat(context.Background(), "/home/tenki/f.bin")

	if !IsCapabilityUnavailable(err) {
		t.Fatalf("expected a capability-unavailable error over the wire, got %T %v", err, err)
	}
}

func TestWriteFileStreamOnLegacyGuestIsCapabilityUnavailable(t *testing.T) {
	t.Parallel()
	dataPlane := &readinessDataPlaneHandler{
		writeStreamErr: connect.NewError(connect.CodeUnimplemented, errors.New("unknown request type: *sandboxv1.GuestRequest_WriteStream")),
	}
	client, _ := newReadinessHarness(t, &readinessEngineHandler{}, dataPlane, WithDataPlaneReadyTimeout(time.Second))
	session := &Session{client: client, ID: "session-1"}

	err := session.WriteFileStream(context.Background(), "/home/tenki/f.bin", strings.NewReader("payload"))

	if !IsCapabilityUnavailable(err) {
		t.Fatalf("expected a capability-unavailable error over the wire, got %T %v", err, err)
	}
}
