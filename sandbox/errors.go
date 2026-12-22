package sandbox

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protowire"
)

// Pure SDK errors
var (
	ErrSessionNotFound         = errors.New("sandbox: session not found")
	ErrSessionExpired          = errors.New("sandbox: session expired")
	ErrSessionTerminated       = errors.New("sandbox: session terminated")
	ErrFileNotFound            = errors.New("sandbox: file not found")
	ErrFileTooLarge            = errors.New("sandbox: file too large for a unary file call")
	ErrInvalidState            = errors.New("sandbox: invalid session state for operation")
	ErrCommandTimeout          = errors.New("sandbox: command execution timed out")
	ErrUnauthorized            = errors.New("sandbox: unauthorized")
	ErrPermissionDenied        = errors.New("sandbox: permission denied")
	ErrQuotaExceeded           = errors.New("sandbox: quota exceeded")
	ErrCapacityUnavailable     = errors.New("sandbox: capacity unavailable, please retry")
	ErrPortLimitExceeded       = errors.New("sandbox: maximum exposed ports reached")
	ErrInboundDisabled         = errors.New("sandbox: inbound access is disabled")
	ErrSSHUnavailable          = errors.New("sandbox: ssh unavailable")
	ErrRateLimited             = errors.New("sandbox: rate limited")
	ErrVolumeNotFound          = errors.New("sandbox: volume not found")
	ErrVolumeInUse             = errors.New("sandbox: volume is attached to a session")
	ErrVolumeSyncPending       = errors.New("sandbox: volume sync back is still pending")
	ErrVolumeLimitExceeded     = errors.New("sandbox: volume limit exceeded")
	ErrGitOperationFailed      = errors.New("sandbox: git operation failed")
	ErrStreamClosed            = errors.New("sandbox: interactive stream closed")
	ErrInvalidResourceConfig   = errors.New("sandbox: invalid resource configuration")
	ErrSnapshotNotFound        = errors.New("sandbox: snapshot not found")
	ErrSnapshotFailed          = errors.New("sandbox: snapshot failed")
	ErrSnapshotWaitTimeout     = errors.New("sandbox: timed out waiting for snapshot to become ready")
	ErrResumeFailed            = errors.New("sandbox: resume failed")
	ErrResumeWaitTimeout       = errors.New("sandbox: timed out waiting for session to resume")
	ErrPauseFailed             = errors.New("sandbox: pause failed")
	ErrSnapshotNotDurable      = errors.New("sandbox: snapshot upload did not become durable")
	ErrTemplateNotFound        = errors.New("sandbox: template not found")
	ErrEgressPolicyNotFound    = errors.New("sandbox: egress policy not found")
	ErrRegistryImageNotFound   = errors.New("sandbox: registry image not found")
	ErrTemplateExists          = errors.New("sandbox: template already exists")
	ErrTemplateBuildNotFound   = errors.New("sandbox: template build not found")
	ErrTemplateBuildFailed     = errors.New("sandbox: template build failed")
	ErrTemplateBuildInProgress = errors.New("sandbox: template build already in progress")
	ErrTemplateRuntimeFailed   = errors.New("sandbox: template runtime failed")
	ErrWaitReadyFailed         = errors.New("sandbox: session created but not ready within wait budget")
	ErrForkFailed              = errors.New("sandbox: fork failed")
	ErrPaginationStalled       = errors.New("sandbox: pagination token did not advance")
	ErrInvalidArgument         = errors.New("sandbox: invalid argument")
	ErrUnavailable             = errors.New("sandbox: service unavailable")
	ErrIncompleteWrite         = errors.New("sandbox: write incomplete")
	// ErrRegistryCredentialNotFound means the registry credential does not exist or belongs to another workspace.
	ErrRegistryCredentialNotFound = errors.New("sandbox: registry credential not found")
	// ErrRegistryCredentialRoleUnavailable means the deployment does not support AWS role registry credentials.
	ErrRegistryCredentialRoleUnavailable = errors.New("sandbox: AWS role registry credentials are not available")
	// ErrBaseImageUnavailable means no host offers the requested base image version yet.
	ErrBaseImageUnavailable error = baseImageUnavailableError{}
)

type baseImageUnavailableError struct{}

func (baseImageUnavailableError) Error() string { return "sandbox: base image unavailable" }

// Unwrap also matches ErrInvalidState, which older SDK versions returned here.
func (baseImageUnavailableError) Unwrap() error { return ErrInvalidState }

const (
	errorInfoType              = "google.rpc.ErrorInfo"
	baseImageUnavailableReason = "BASE_IMAGE_UNAVAILABLE"
)

// errorInfoReason reads the reason of a google.rpc.ErrorInfo detail, or "" when the error carries none.
func errorInfoReason(err *connect.Error) string {
	for _, detail := range err.Details() {
		if detail.Type() != errorInfoType {
			continue
		}
		for b := detail.Bytes(); len(b) > 0; {
			num, typ, n := protowire.ConsumeTag(b)
			if n < 0 {
				break
			}
			b = b[n:]
			if num == 1 && typ == protowire.BytesType {
				value, m := protowire.ConsumeBytes(b)
				if m < 0 {
					break
				}
				return string(value)
			}
			if n = protowire.ConsumeFieldValue(num, typ, b); n < 0 {
				break
			}
			b = b[n:]
		}
	}
	return ""
}

var (
	ErrStorageConnectionNotFound = errors.New("sandbox: storage connection not found")
	ErrStorageMountNotFound      = errors.New("sandbox: storage mount not found")
	// ErrStorageMountAttachCancelled means a detach of the same mount landed before the attach finished.
	ErrStorageMountAttachCancelled = errors.New("sandbox: storage mount attach cancelled by a detach")
	// ErrStorageConnectionDisabled means Luxor disabled the storage connection; contact support to restore it.
	ErrStorageConnectionDisabled = errors.New("sandbox: storage connection disabled by Luxor")
)

// Container image failures; a *ContainerImageError matches one of these and ErrTemplateBuildFailed.
var (
	ErrContainerImageUnsupported = errors.New("sandbox: container image not supported")
	ErrContainerImageTooLarge    = errors.New("sandbox: container image too large")
	ErrContainerImagePullFailed  = errors.New("sandbox: container image pull failed")
)

// Same table as CONTAINER_IMAGE_ERRORS in errors.ts and _CONTAINER_IMAGE_ERRORS in errors.py.
var containerImageErrorKinds = map[string]error{
	"IMAGE_NO_SHELL":                      ErrContainerImageUnsupported,
	"IMAGE_PLATFORM_UNSUPPORTED":          ErrContainerImageUnsupported,
	"IMAGE_MANIFEST_UNSUPPORTED":          ErrContainerImageUnsupported,
	"IMAGE_LAYER_INVALID":                 ErrContainerImageUnsupported,
	"IMAGE_TOO_LARGE":                     ErrContainerImageTooLarge,
	"IMAGE_DISK_TOO_SMALL":                ErrContainerImageTooLarge,
	"IMAGE_PULL_FAILED":                   ErrContainerImagePullFailed,
	"IMAGE_NOT_FOUND":                     ErrContainerImagePullFailed,
	"IMAGE_UNAUTHORIZED":                  ErrContainerImagePullFailed,
	"IMAGE_REGISTRY_CREDENTIAL_MISSING":   ErrContainerImagePullFailed,
	"IMAGE_REGISTRY_CREDENTIAL_AMBIGUOUS": ErrContainerImagePullFailed,
	"IMAGE_REGISTRY_AUTH_FAILED":          ErrContainerImagePullFailed,
	"IMAGE_REGISTRY_BLOCKED":              ErrContainerImagePullFailed,
	"IMAGE_DIGEST_MISMATCH":               ErrContainerImagePullFailed,
}

var containerImageCodeRe = regexp.MustCompile(`^(IMAGE_[A-Z_]+): `)

// ContainerImageError is a container image base that failed to resolve, pull or convert.
// Build is nil when BuildTemplate rejected the image before a build started; otherwise
// the error also unwraps to *TemplateBuildFailedError.
type ContainerImageError struct {
	// Code is the server's IMAGE_* failure code.
	Code    string
	Message string
	Build   *TemplateBuild
	kind    error
	err     error
}

func (e *ContainerImageError) Error() string { return e.kind.Error() + ": " + e.Message }

func (e *ContainerImageError) Unwrap() error { return e.err }

func (e *ContainerImageError) Is(target error) bool {
	return target == e.kind || target == ErrTemplateBuildFailed
}

// templateBuildFailedError is the error a FAILED build returns.
func templateBuildFailedError(build *TemplateBuild) error {
	failed := &TemplateBuildFailedError{Build: build}
	if build.Failure == nil {
		return failed
	}
	kind, ok := containerImageErrorKinds[build.Failure.Code]
	if !ok {
		return failed
	}
	return &ContainerImageError{Code: build.Failure.Code, Message: build.Failure.Message, Build: build, kind: kind, err: failed}
}

// ErrContainerImageNotReady matches a *ContainerImageNotReadyError.
var ErrContainerImageNotReady = errors.New("sandbox: container image not ready")

// Same pattern as IMAGE_NOT_READY in errors.ts and _IMAGE_NOT_READY in errors.py.
var imageNotReadyRe = regexp.MustCompile(`^IMAGE_NOT_READY: .*template build ([0-9a-f-]{36})`)

// ContainerImageNotReadyError is a create from a container image that is still
// being prepared; BuildID is the template build to follow before retrying the create.
type ContainerImageNotReadyError struct {
	BuildID string
	Message string
	err     error
}

func (e *ContainerImageNotReadyError) Error() string { return e.Message }

func (e *ContainerImageNotReadyError) Unwrap() error { return e.err }

func (e *ContainerImageNotReadyError) Is(target error) bool {
	return target == ErrContainerImageNotReady
}

// imageNotReadyBuildID returns the build a create that answered IMAGE_NOT_READY waits on, or "".
func imageNotReadyBuildID(err error) string {
	var connectErr *connect.Error
	if !errors.As(err, &connectErr) || connectErr.Code() != connect.CodeFailedPrecondition {
		return ""
	}
	if m := imageNotReadyRe.FindStringSubmatch(connectErr.Message()); m != nil {
		return m[1]
	}
	return ""
}

func containerImageRPCError(message string, err error) error {
	m := containerImageCodeRe.FindStringSubmatch(message)
	if m == nil {
		return nil
	}
	kind, ok := containerImageErrorKinds[m[1]]
	if !ok {
		return nil
	}
	return &ContainerImageError{Code: m[1], Message: message, kind: kind, err: err}
}

// UnavailableError is a transient Unavailable rejection that satisfies errors.Is(err, ErrUnavailable).
type UnavailableError struct {
	Err error
}

func (e *UnavailableError) Error() string {
	if e == nil || e.Err == nil {
		return ErrUnavailable.Error()
	}
	return ErrUnavailable.Error() + ": " + e.Err.Error()
}

func (e *UnavailableError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *UnavailableError) Is(target error) bool {
	return target == ErrUnavailable
}

func (e *UnavailableError) IsRetryable() bool { return true }

// WaitReadyFailedError carries a session admitted before its readiness wait failed.
type WaitReadyFailedError struct {
	Session *Session
	Err     error
}

func (e *WaitReadyFailedError) Error() string {
	if e == nil || e.Err == nil {
		return ErrWaitReadyFailed.Error()
	}
	return ErrWaitReadyFailed.Error() + ": " + e.Err.Error()
}

func (e *WaitReadyFailedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *WaitReadyFailedError) Is(target error) bool {
	return target == ErrWaitReadyFailed
}

// ForkFailedError reports a fork that failed after its snapshot was created. Sessions holds the
// children created before the failure; they keep running until closed.
type ForkFailedError struct {
	SnapshotID string
	Sessions   []*Session
	Err        error
}

func (e *ForkFailedError) Error() string {
	if e == nil || e.Err == nil {
		return ErrForkFailed.Error()
	}
	return ErrForkFailed.Error() + ": " + e.Err.Error()
}

func (e *ForkFailedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *ForkFailedError) Is(target error) bool {
	return target == ErrForkFailed
}

type TemplateRuntimeFailedError struct {
	Session *Session
	Reason  string
	Err     error
}

func (e *TemplateRuntimeFailedError) Error() string {
	if e == nil || e.Reason == "" {
		return ErrTemplateRuntimeFailed.Error()
	}
	return ErrTemplateRuntimeFailed.Error() + ": " + e.Reason
}

func (e *TemplateRuntimeFailedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *TemplateRuntimeFailedError) Is(target error) bool {
	return target == ErrTemplateRuntimeFailed
}

// FileTooLargeError means a unary ReadFile or WriteFile refused a file above MaxBytes; use ReadStream
// or WriteStream instead. Operation is "ReadFile" or "WriteFile". SizeBytes is a lower bound when the
// guest could not stat the file's size.
type FileTooLargeError struct {
	Operation string
	SizeBytes int64
	MaxBytes  int64
	Err       error
}

func (e *FileTooLargeError) Error() string {
	if e == nil {
		return ErrFileTooLarge.Error()
	}
	return fmt.Sprintf("sandbox: file too large for %s: size_bytes=%d max_bytes=%d", e.Operation, e.SizeBytes, e.MaxBytes)
}

func (e *FileTooLargeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *FileTooLargeError) Is(target error) bool {
	return target == ErrFileTooLarge
}

// Same pattern as FILE_TOO_LARGE in errors.ts and _FILE_TOO_LARGE in errors.py.
var fileTooLargeRe = regexp.MustCompile(`file too large for (ReadFile|WriteFile): size_bytes=(\d{1,18}) max_bytes=(\d{1,18})`)

func fileTooLargeFromMessage(msg string, err error) *FileTooLargeError {
	m := fileTooLargeRe.FindStringSubmatch(msg)
	if m == nil {
		return nil
	}
	size, sizeErr := strconv.ParseInt(m[2], 10, 64)
	limit, limitErr := strconv.ParseInt(m[3], 10, 64)
	if sizeErr != nil || limitErr != nil {
		return nil
	}
	return &FileTooLargeError{Operation: m[1], SizeBytes: size, MaxBytes: limit, Err: err}
}

// A guest agent without a primitive answers with this text; older node agents relay it as Internal, newer as Unimplemented.
// Same pattern as LEGACY_GUEST_UNKNOWN_REQUEST in errors.ts and _LEGACY_GUEST_UNKNOWN_REQUEST in errors.py.
var legacyGuestUnknownRequestRe = regexp.MustCompile(`unknown request type: \*sandboxv1\.GuestRequest_(\w+)`)

func legacyGuestCapabilityError(msg string, err error) *CapabilityUnavailableError {
	m := legacyGuestUnknownRequestRe.FindStringSubmatch(msg)
	if m == nil {
		return nil
	}
	return &CapabilityUnavailableError{Primitive: m[1], Message: msg, Err: err}
}

// errSessionHandleClosed is a session handle closed or released, whatever the call.
var errSessionHandleClosed = errors.New("sandbox: session handle closed or released")

// errRunAsUserUnsupported is a host that would ignore RunOptions.User and run the command as the session user.
const errRunAsUserUnsupported = "this sandbox's host does not support running commands as a user"

const errFileUserUnsupported = "this sandbox's host does not support file calls as a user"

type CapabilityUnavailableError struct {
	Primitive string
	Message   string
	Err       error
}

func (e *CapabilityUnavailableError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// IsCapabilityUnavailable reports whether err means the server/image lacks a
// requested primitive. Matches both authoritative CapabilityUnavailableError
// and the watchdog-emitted PrimitiveTimeoutError so existing fallback paths
// keep working; callers that want to discriminate use IsPrimitiveTimeout.
func IsCapabilityUnavailable(err error) bool {
	var unavailable *CapabilityUnavailableError
	if errors.As(err, &unavailable) {
		return true
	}
	var timeout *PrimitiveTimeoutError
	return errors.As(err, &timeout)
}

func (e *CapabilityUnavailableError) Error() string {
	if e == nil {
		return "sandbox: capability unavailable"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Primitive != "" {
		return "sandbox: capability unavailable: " + e.Primitive
	}
	return "sandbox: capability unavailable"
}

type DataPlaneNotReadyError struct {
	Message  string
	Err      error
	Terminal bool
}

func IsDataPlaneNotReady(err error) bool {
	var target *DataPlaneNotReadyError
	return errors.As(err, &target)
}

func isPausedSessionStateError(err error) bool {
	if err == nil || !errors.Is(err, ErrInvalidState) {
		return false
	}
	msg := strings.ToUpper(err.Error())
	return strings.Contains(msg, "STATE=PAUSED") || strings.Contains(msg, "STATE = PAUSED")
}

func (e *DataPlaneNotReadyError) Error() string {
	if e == nil {
		return "sandbox: data-plane edge route not ready"
	}
	if e.Message != "" {
		return e.Message
	}
	return "sandbox: data-plane edge route not ready"
}

func (e *DataPlaneNotReadyError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *DataPlaneNotReadyError) IsRetryable() bool {
	return e == nil || !e.Terminal
}

type PrimitiveTimeoutError struct {
	Primitive string
	Message   string
}

func IsPrimitiveTimeout(err error) bool {
	var t *PrimitiveTimeoutError
	return errors.As(err, &t)
}

func (e *PrimitiveTimeoutError) Error() string {
	if e == nil {
		return "sandbox: primitive timed out waiting for guest-agent reply"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Primitive != "" {
		return "sandbox: " + e.Primitive + " timed out waiting for guest-agent reply"
	}
	return "sandbox: primitive timed out waiting for guest-agent reply"
}

// SessionTerminatedError means the platform tore the sandbox session down while
// a stream or wait was open — the operation did not finish, so the caller can
// retry on a fresh session. Cause is the machine-readable termination cause, e.g.
// "guest_agent_liveness". It satisfies errors.Is(err, ErrSessionTerminated) so
// callers written against the sentinel keep working.
type SessionTerminatedError struct {
	Primitive string
	Cause     string
	Message   string
}

func IsSessionTerminated(err error) bool {
	return errors.Is(err, ErrSessionTerminated)
}

func (e *SessionTerminatedError) Is(target error) bool {
	return target == ErrSessionTerminated
}

func (e *SessionTerminatedError) Error() string {
	if e == nil {
		return "sandbox: session terminated by the platform"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != "" {
		return "sandbox: session terminated by the platform: " + e.Cause
	}
	return "sandbox: session terminated by the platform"
}

func (e *SessionTerminatedError) IsRetryable() bool { return true }

// GitOperationFailedError classifies an in-guest git failure surfaced by
// node-agent as FailedPrecondition.
type GitOperationFailedError struct {
	Message   string
	Stderr    string
	ExitCode  *int
	Retryable bool
	Err       error
}

func IsGitOperationFailed(err error) bool {
	var t *GitOperationFailedError
	return errors.As(err, &t)
}

func (e *GitOperationFailedError) Error() string {
	if e == nil || e.Message == "" {
		return ErrGitOperationFailed.Error()
	}
	return e.Message
}

func (e *GitOperationFailedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func (e *GitOperationFailedError) IsRetryable() bool {
	return e != nil && e.Retryable
}

// Git failure classification — see the matching block in errors.ts / errors.py.
var (
	gitFailureRe   = regexp.MustCompile(`(?i)git .*failed \(exit_code=`)
	gitExitCodeRe  = regexp.MustCompile(`\(exit_code=(\d+)\)`)
	gitStderrRe    = regexp.MustCompile(`(?s); check the repository, ref and access token: (.+)`)
	transientGitRe = regexp.MustCompile(`(?i)Recv failure|Connection reset by peer|Could not resolve host|Failed to connect|Connection timed out|TLS|gnutls_handshake|SSL_ERROR|RPC failed|HTTP 5\d\d|\b(429|503)\b|early EOF|remote end hung up unexpectedly|unexpected disconnect`)
	terminalGitRe  = regexp.MustCompile(`(?i)Authentication failed|could not read Username|terminal prompts disabled|Repository not found|fatal: repository .* not found|Permission denied|\b403\b|invalid credentials|pathspec|did not match any`)
)

// mapTemplateSpecError surfaces a typed error only when every violation belongs to the spec.
func mapTemplateSpecError(err error) error {
	if validationErr := templateSpecViolationsFromError(err); validationErr != nil {
		return validationErr
	}
	return mapError(err)
}

func templateSpecViolationsFromError(err error) *TemplateSpecValidationError {
	var connectErr *connect.Error
	if err == nil || !errors.As(err, &connectErr) || connectErr.Code() != connect.CodeInvalidArgument {
		return nil
	}
	var violations []TemplateSpecViolation
	for _, detail := range connectErr.Details() {
		value, valueErr := detail.Value()
		if valueErr != nil {
			continue
		}
		protoViolations, ok := value.(*validate.Violations)
		if !ok {
			continue
		}
		for _, violation := range protoViolations.GetViolations() {
			path := violation.GetField().GetElements()
			if len(path) == 0 {
				return nil
			}
			switch path[0].GetFieldName() {
			case "builder_spec", "builderSpec", "base", "container_image", "containerImage", "spec_version", "specVersion",
				"workdir", "context", "build", "steps", "runtime", "user":
			case "resources":
				// TemplateBuildSpec.resources is field 8. Legacy create/update resources is field 7.
				if path[0].GetFieldNumber() != 8 {
					return nil
				}
			default:
				return nil
			}
			violations = append(violations, TemplateSpecViolation{
				Field:   validateFieldPathString(violation.GetField()),
				Rule:    violation.GetRuleId(),
				Message: violation.GetMessage(),
			})
		}
	}
	if len(violations) == 0 {
		return nil
	}
	return &TemplateSpecValidationError{Violations: violations}
}

func validateFieldPathString(path *validate.FieldPath) string {
	if path == nil {
		return ""
	}
	var builder strings.Builder
	for _, element := range path.GetElements() {
		if name := element.GetFieldName(); name != "" {
			if builder.Len() > 0 {
				builder.WriteByte('.')
			}
			builder.WriteString(lowerCamelFieldName(name))
		}
		switch subscript := element.GetSubscript().(type) {
		case *validate.FieldPathElement_Index:
			fmt.Fprintf(&builder, "[%d]", subscript.Index)
		case *validate.FieldPathElement_StringKey:
			fmt.Fprintf(&builder, "[%q]", subscript.StringKey)
		case *validate.FieldPathElement_IntKey:
			fmt.Fprintf(&builder, "[%d]", subscript.IntKey)
		case *validate.FieldPathElement_UintKey:
			fmt.Fprintf(&builder, "[%d]", subscript.UintKey)
		case *validate.FieldPathElement_BoolKey:
			fmt.Fprintf(&builder, "[%t]", subscript.BoolKey)
		}
	}
	return builder.String()
}

// lowerCamelFieldName spells a proto field name as the spec JSON and client-side violations do: container_image is
// containerImage.
func lowerCamelFieldName(name string) string {
	head, rest, found := strings.Cut(name, "_")
	if !found {
		return name
	}
	var builder strings.Builder
	builder.WriteString(head)
	for _, part := range strings.Split(rest, "_") {
		if part == "" {
			continue
		}
		builder.WriteString(strings.ToUpper(part[:1]) + part[1:])
	}
	return builder.String()
}

func mapError(err error) error {
	if err == nil {
		return nil
	}

	var connectErr *connect.Error
	if !errors.As(err, &connectErr) {
		return err
	}
	if isEdgeNotReady(err) {
		return dataPlaneNotReadyError(err)
	}
	if unavailable := legacyGuestCapabilityError(connectErr.Message(), err); unavailable != nil {
		return unavailable
	}

	msg := strings.ToLower(connectErr.Message())

	switch connectErr.Code() {
	case connect.CodeUnauthenticated:
		return sentinelError(ErrUnauthorized, err)
	case connect.CodePermissionDenied:
		return sentinelError(ErrPermissionDenied, err)
	case connect.CodeNotFound:
		return notFoundError(msg, err)
	case connect.CodeAlreadyExists:
		if strings.Contains(msg, "template") {
			return sentinelError(ErrTemplateExists, err)
		}
		return err
	case connect.CodeDeadlineExceeded:
		return sentinelError(ErrCommandTimeout, err)
	case connect.CodeResourceExhausted:
		if tooLarge := fileTooLargeFromMessage(connectErr.Message(), err); tooLarge != nil {
			return tooLarge
		}
		if strings.Contains(msg, "maximum exposed ports") {
			return sentinelError(ErrPortLimitExceeded, err)
		}
		if strings.Contains(msg, "volume") {
			return sentinelError(ErrVolumeLimitExceeded, err)
		}
		if strings.Contains(msg, "rate limit") {
			return sentinelError(ErrRateLimited, err)
		}
		if strings.Contains(msg, "capacity") {
			return sentinelError(ErrCapacityUnavailable, err)
		}
		return sentinelError(ErrQuotaExceeded, err)
	case connect.CodeFailedPrecondition:
		if errorInfoReason(connectErr) == baseImageUnavailableReason {
			return sentinelError(ErrBaseImageUnavailable, err)
		}
		if buildID := imageNotReadyBuildID(err); buildID != "" {
			return &ContainerImageNotReadyError{BuildID: buildID, Message: connectErr.Message(), err: err}
		}
		if imageErr := containerImageRPCError(connectErr.Message(), err); imageErr != nil {
			return imageErr
		}
		return failedPreconditionError(msg, connectErr.Message(), err)
	case connect.CodeInvalidArgument:
		// connect-go codes a GOAWAY-cut stream "protocol error: incomplete envelope"; that is transport, not a bad argument.
		if strings.Contains(msg, "protocol error") {
			return err
		}
		return sentinelError(ErrInvalidArgument, err)
	case connect.CodeAborted:
		if strings.Contains(msg, "cancelled by a detach") {
			return sentinelError(ErrStorageMountAttachCancelled, err)
		}
		if strings.HasPrefix(msg, "resume failed") {
			return sentinelError(ErrResumeFailed, err)
		}
		return err
	case connect.CodeUnavailable:
		if strings.Contains(msg, "ssh") {
			return sentinelError(ErrSSHUnavailable, err)
		}
		return &UnavailableError{Err: err}
	default:
		return err
	}
}

// sentinelError puts err under a typed sentinel. The text names the sentinel and the engine's
// message once, without the Connect code; errors.Is and errors.As still reach both.
func sentinelError(sentinel, err error) error {
	return &typedError{sentinel: sentinel, err: err}
}

type typedError struct {
	sentinel error
	err      error
}

func (e *typedError) Error() string {
	connectErr, ok := e.err.(*connect.Error)
	if !ok {
		return e.sentinel.Error() + ": " + e.err.Error()
	}
	msg := connectErr.Message()
	if strings.HasPrefix(msg, e.sentinel.Error()) {
		return msg
	}
	if msg == "" {
		return e.sentinel.Error()
	}
	return e.sentinel.Error() + ": " + msg
}

func (e *typedError) Unwrap() []error { return []error{e.sentinel, e.err} }

// notFoundError picks the typed NotFound error from the engine's message.
func notFoundError(msg string, err error) error {
	switch {
	// Matched as a prefix first: the message ends with caller-chosen policy names.
	case strings.HasPrefix(msg, "egress polic"):
		return sentinelError(ErrEgressPolicyNotFound, err)
	case strings.Contains(msg, "storage connection"):
		return sentinelError(ErrStorageConnectionNotFound, err)
	case strings.Contains(msg, "storage mount"):
		return sentinelError(ErrStorageMountNotFound, err)
	case strings.Contains(msg, "template build"):
		return sentinelError(ErrTemplateBuildNotFound, err)
	case strings.Contains(msg, "template"):
		return sentinelError(ErrTemplateNotFound, err)
	case strings.Contains(msg, "registry image"):
		return sentinelError(ErrRegistryImageNotFound, err)
	case strings.Contains(msg, "registry credential"):
		return sentinelError(ErrRegistryCredentialNotFound, err)
	case strings.Contains(msg, "no such file or directory"):
		return sentinelError(ErrFileNotFound, err)
	case strings.Contains(msg, "session"):
		return sentinelError(ErrSessionNotFound, err)
	case strings.Contains(msg, "snapshot"):
		return sentinelError(ErrSnapshotNotFound, err)
	case strings.Contains(msg, "volume"):
		return sentinelError(ErrVolumeNotFound, err)
	case strings.Contains(msg, "artifact"):
		return sentinelError(ErrSessionExpired, err)
	default:
		return sentinelError(ErrSessionNotFound, err)
	}
}

// mapWriteError maps errors from write RPCs, the only RPCs whose DATA_LOSS means an incomplete write.
func mapWriteError(err error) error {
	if connect.CodeOf(err) == connect.CodeDataLoss {
		return sentinelError(ErrIncompleteWrite, err)
	}
	return mapError(err)
}

// incompleteWriteError reports a write the sandbox acknowledged without saving every byte sent.
func incompleteWriteError(path string, sent, written int64) error {
	return fmt.Errorf("%w: %s: sent %d bytes, sandbox wrote %d", ErrIncompleteWrite, path, sent, written)
}

func gitOperationError(msg string, err error) error {
	var exitCode *int
	if m := gitExitCodeRe.FindStringSubmatch(msg); m != nil {
		if n, convErr := strconv.Atoi(m[1]); convErr == nil {
			exitCode = &n
		}
	}
	stderr := ""
	if m := gitStderrRe.FindStringSubmatch(msg); m != nil {
		stderr = m[1]
	}
	return &GitOperationFailedError{
		Message:   msg,
		Stderr:    stderr,
		ExitCode:  exitCode,
		Retryable: transientGitRe.MatchString(msg) && !terminalGitRe.MatchString(msg),
		Err:       err,
	}
}

func failedPreconditionError(msg, message string, err error) error {
	switch {
	case strings.Contains(msg, "disabled by luxor"), strings.Contains(msg, "disabled by tenki"):
		return sentinelError(ErrStorageConnectionDisabled, err)
	case strings.Contains(msg, "snapshot not yet durable"):
		return sentinelError(ErrSnapshotNotDurable, err)
	case strings.Contains(msg, "host advertises"): // engines that predate the BASE_IMAGE_UNAVAILABLE reason
		return sentinelError(ErrBaseImageUnavailable, err)
	case strings.Contains(msg, "template build already in progress"), strings.Contains(msg, "build in progress"):
		return sentinelError(ErrTemplateBuildInProgress, err)
	case strings.Contains(msg, "terminated"):
		return sentinelError(ErrSessionTerminated, err)
	case gitFailureRe.MatchString(message):
		return gitOperationError(message, err)
	case strings.Contains(msg, "sync_pending"), strings.Contains(msg, "sync pending"):
		return sentinelError(ErrVolumeSyncPending, err)
	case strings.Contains(msg, "volume is attached") || strings.Contains(msg, "volume is in use"):
		return sentinelError(ErrVolumeInUse, err)
	case strings.Contains(msg, "inbound access is disabled"):
		return sentinelError(ErrInboundDisabled, err)
	case strings.Contains(msg, "role registry credentials are not available"):
		return sentinelError(ErrRegistryCredentialRoleUnavailable, err)
	case strings.Contains(msg, "ssh"):
		return sentinelError(ErrSSHUnavailable, err)
	case strings.Contains(msg, "already running"):
		return sentinelError(ErrInvalidState, err)
	case strings.Contains(msg, "not ready"):
		return sentinelError(ErrInvalidState, err)
	default:
		return sentinelError(ErrInvalidState, err)
	}
}
