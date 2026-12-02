package sandbox

import (
	"errors"
	"testing"

	"connectrpc.com/connect"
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

	tests := []struct {
		name          string
		message       string
		wantRetryable bool
		wantStderr    string
	}{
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
