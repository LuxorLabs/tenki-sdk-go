package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *Session) ListStorageMounts(ctx context.Context) ([]StorageMount, error) {
	resp, err := s.client.sandbox.ListStorageMounts(ctx, connect.NewRequest(&sandboxv1.ListStorageMountsRequest{SessionId: s.ID}))
	if err != nil {
		return nil, mapError(err)
	}
	mounts := make([]StorageMount, 0, len(resp.Msg.GetMounts()))
	for _, mount := range resp.Msg.GetMounts() {
		mounts = append(mounts, storageMountFromProto(mount))
	}
	return mounts, nil
}

func (s *Session) AttachStorageMount(ctx context.Context, spec StorageMountSpec) (*StorageMount, error) {
	resp, err := s.client.sandbox.AttachStorageMount(ctx, connect.NewRequest(&sandboxv1.AttachStorageMountRequest{
		SessionId: s.ID,
		Mount:     storageMountSpecToProto(spec),
	}))
	if err != nil {
		return nil, mapError(err)
	}
	mount := storageMountFromProto(resp.Msg.GetMount())
	return &mount, nil
}

func (s *Session) DetachStorageMount(ctx context.Context, mountID string) error {
	_, err := s.client.sandbox.DetachStorageMount(ctx, connect.NewRequest(&sandboxv1.DetachStorageMountRequest{
		SessionId: s.ID,
		MountId:   strings.TrimSpace(mountID),
	}))
	return mapError(err)
}

// SessionState mirrors session lifecycle states from service contract.
type SessionState string

type RuntimeState string

// NetworkMode reports whether the platform limits the session's outbound network.
type NetworkMode string

// NetworkRestrictionReason reports why a session's network is restricted.
type NetworkRestrictionReason string

// WildcardStatus reports the readiness of the workspace wildcard domain
// backing a wildcard-scheme preview URL (the workspace's per-region wildcard
// certificate). It mirrors the service contract's WildcardStatus enum. A
// wildcard-scheme preview URL exists immediately but only starts serving once
// its workspace domain is READY.
type WildcardStatus string

const (
	SessionStateUnspecified  SessionState = "UNSPECIFIED"
	SessionStateCreating     SessionState = "CREATING"
	SessionStateRunning      SessionState = "RUNNING"
	SessionStatePaused       SessionState = "PAUSED"
	SessionStateUserShutdown SessionState = "USER_SHUTDOWN"
	SessionStatePausing      SessionState = "PAUSING"
	SessionStateResuming     SessionState = "RESUMING"
	SessionStateTerminating  SessionState = "TERMINATING"
	SessionStateTerminated   SessionState = "TERMINATED"

	RuntimeStateUnspecified RuntimeState = "UNSPECIFIED"
	RuntimeStateStarting    RuntimeState = "STARTING"
	RuntimeStateReady       RuntimeState = "READY"
	RuntimeStateFailed      RuntimeState = "FAILED"
	RuntimeStateStopped     RuntimeState = "STOPPED"

	NetworkModeUnspecified NetworkMode = "UNSPECIFIED"
	NetworkModeFull        NetworkMode = "FULL"
	// NetworkModeRestricted limits outbound traffic to the platform's allowlist of developer services.
	NetworkModeRestricted NetworkMode = "RESTRICTED"

	NetworkRestrictionReasonUnspecified NetworkRestrictionReason = "UNSPECIFIED"
	// NetworkRestrictionReasonNeverPurchased means the workspace has not purchased credits.
	NetworkRestrictionReasonNeverPurchased NetworkRestrictionReason = "NEVER_PURCHASED"

	WildcardStatusUnspecified WildcardStatus = "UNSPECIFIED"
	WildcardStatusPending     WildcardStatus = "PENDING"
	WildcardStatusReady       WildcardStatus = "READY"
	WildcardStatusFailed      WildcardStatus = "FAILED"
	WildcardStatusDisabled    WildcardStatus = "DISABLED"
)

// Session is SDK view of sandbox session.
type Session struct {
	client *Client

	Git *Git

	localDataPlaneHints dataPlaneEndpointHints
	dataPlaneMu         sync.RWMutex
	dataPlaneEndpoint   string
	dataPlaneCredential secret
	// dataPlaneCredentialEndpoint is the endpoint dataPlaneCredential was minted
	// for; empty means unbound, and the first endpoint resolved adopts it.
	dataPlaneCredentialEndpoint string
	dataPlaneExpiresAt          time.Time
	// runAsUserSupported is the current credential's word that the session's host honours RunOptions.User.
	runAsUserSupported bool
	// fileUserSupported is the current credential's word that the session's host honours a file call's user.
	fileUserSupported bool
	dataPlaneClient   sandboxv1connect.SandboxSessionDataPlaneServiceClient
	dataPlaneRelease  func()
	dataPlaneFromHint bool
	// dataPlaneLanes are extra connections to the data-plane host (lane i+1) for parallel transfers.
	dataPlaneLanes        []sandboxv1connect.SandboxSessionDataPlaneServiceClient
	dataPlaneLaneReleases []func()
	// parallelWritesUnavailable is set once this sandbox refused a parallel write, so later large writes use one stream.
	parallelWritesUnavailable atomic.Bool

	// renewalDones carries the exit signal of every renewal loop not yet waited
	// for, so a caller can wait for them to be gone rather than only signalled.
	renewalCancel context.CancelFunc
	renewalDones  []chan struct{}

	// dataPlaneClosed is set by Close so a response in flight across it cannot
	// revive the renewal loop or the transport.
	dataPlaneClosed bool

	// dataPlaneProbeMu serializes the readiness probe and is held across its
	// network call.
	dataPlaneProbeMu sync.Mutex

	// dataPlaneVerifiedMu must stay separate from dataPlaneProbeMu: the probe
	// re-enters this state through the interceptor's reauth path, so sharing
	// one mutex self-deadlocks the session.
	dataPlaneVerifiedMu sync.Mutex
	// dataPlaneVerifiedClient records the client whose edge route is known to
	// serve. The per-session edge (Edge) route is published by the engine and
	// applied asynchronously, so the endpoint can be handed back before the
	// route is serving; early requests hit the edge's default 404. The gate
	// probes until the route serves so the first real op never races the apply.
	dataPlaneVerifiedClient sandboxv1connect.SandboxSessionDataPlaneServiceClient

	// closeMu serializes Close; closeDone short-circuits it once terminated,
	// while a failed Close stays retryable.
	closeMu   sync.Mutex
	closeDone bool
	released  bool

	// dataPlaneWarmOnce opens the connection once the endpoint is known so the first real op skips the handshake.
	dataPlaneWarmOnce sync.Once

	egress SessionEgressPolicy

	ID                        string
	Name                      string
	State                     SessionState
	OwnerType                 string
	OwnerID                   string
	WorkspaceID               string
	InboundEnabled            bool
	OutboundEnabled           bool
	CPUCores                  int32
	MemoryMB                  int32
	DiskSizeGB                int32
	TimeoutAt                 time.Time
	IdleTimeoutMinutes        *int32
	LastActivityAt            time.Time
	PausedAt                  time.Time
	PauseSnapshotID           string
	PauseRetention            *time.Duration
	PauseExpiresAt            *time.Time
	Sticky                    bool
	Metadata                  map[string]string
	Tags                      []string
	VolumeMounts              []VolumeMount
	PauseSnapshot             *Snapshot
	LastResumeError           string
	TerminalError             string
	RuntimeState              RuntimeState
	RuntimeError              string
	GuestControlDenied        bool
	ZeroDataRetention         bool
	BaseImageID               string // Base image the rootfs descends from, such as "sandbox" or "sandbox-v2".
	HasRuntimeSecrets         bool   // Includes guest environment/files and authorized HTTPS request injection.
	SourceRegistryImageID     string
	SourceSnapshotID          string
	SourceRegistryWorkspaceID string
	SourceRegistryRef         string
	SourceTemplateID          string
	Warnings                  []SandboxWarning
	TailnetStatus             *TailnetStatus
	NetworkMode               NetworkMode
	NetworkRestrictionReason  NetworkRestrictionReason // Unspecified unless NetworkMode is restricted.
}

// SessionEgressPolicy uses tailnet policy for empty allowlists when attached; otherwise they are unrestricted.
type PublicEgress struct {
	TCPPorts []uint32 `json:"tcp_ports"`
	UDPPorts []uint32 `json:"udp_ports"`
}

type SessionEgressPolicy struct {
	PublicEgress   *PublicEgress
	AllowDomains   []string
	AllowCIDRs     []string
	InterceptHTTPS bool
	AllowedPorts   []uint32
	HTTPRules      []EgressHTTPRule
	// PolicyNames are the named workspace egress policies pinned at create; the other fields hold their merged expansion.
	PolicyNames []string
}

// EgressHTTPRule admits matching HTTP requests on an intercepting session. Domains take the allow-domain grammar plus "*",
// empty Methods match any method, and at most one path field may be set; PathRegex is RE2 and must match the whole path.
type EgressHTTPRule struct {
	Domains    []string
	Methods    []string
	PathExact  string
	PathPrefix string
	PathRegex  string
}

func egressPolicyFromProto(p *sandboxv1.SessionEgressPolicy) SessionEgressPolicy {
	if p == nil {
		return SessionEgressPolicy{}
	}
	policy := SessionEgressPolicy{
		PublicEgress:   publicEgressFromProto(p.GetPublicEgress()),
		AllowDomains:   append([]string(nil), p.GetAllowDomains()...),
		AllowCIDRs:     append([]string(nil), p.GetAllowCidrs()...),
		InterceptHTTPS: p.GetInterceptHttps(),
		AllowedPorts:   append([]uint32(nil), p.GetAllowedPorts()...),
	}
	for _, rule := range p.GetHttpRules() {
		policy.HTTPRules = append(policy.HTTPRules, EgressHTTPRule{
			Domains:    append([]string(nil), rule.GetDomains()...),
			Methods:    append([]string(nil), rule.GetMethods()...),
			PathExact:  rule.GetExact(),
			PathPrefix: rule.GetPrefix(),
			PathRegex:  rule.GetRegex(),
		})
	}
	return policy
}

func egressHTTPRulesToProto(rules []EgressHTTPRule) ([]*sandboxv1.SessionEgressHttpRule, error) {
	result := make([]*sandboxv1.SessionEgressHttpRule, 0, len(rules))
	for _, rule := range rules {
		message := &sandboxv1.SessionEgressHttpRule{
			Domains: append([]string(nil), rule.Domains...),
			Methods: append([]string(nil), rule.Methods...),
		}
		set := 0
		for _, path := range []string{rule.PathExact, rule.PathPrefix, rule.PathRegex} {
			if path != "" {
				set++
			}
		}
		switch {
		case set > 1:
			return nil, errors.New("sandbox: an egress HTTP rule may set only one of PathExact, PathPrefix, PathRegex")
		case rule.PathExact != "":
			message.Path = &sandboxv1.SessionEgressHttpRule_Exact{Exact: rule.PathExact}
		case rule.PathPrefix != "":
			message.Path = &sandboxv1.SessionEgressHttpRule_Prefix{Prefix: rule.PathPrefix}
		case rule.PathRegex != "":
			message.Path = &sandboxv1.SessionEgressHttpRule_Regex{Regex: rule.PathRegex}
		}
		result = append(result, message)
	}
	return result, nil
}

type ExposedPort struct {
	Port         int32
	PreviewURL   string
	ExpiresAt    *time.Time
	PreviewURLID string
	Slug         string
	// Wildcard reports whether subdomain support is enabled for this exposure.
	Wildcard bool
	// WildcardStatus reports readiness of the wildcard subdomain provisioning.
	// It is meaningful only when Wildcard is true.
	WildcardStatus WildcardStatus
	// WildcardStatusReason carries an actionable reason when WildcardStatus is
	// WildcardStatusFailed; empty otherwise.
	WildcardStatusReason string
}

const (
	volumeAttachmentStateDetached = "DETACHED"
)

func newSession(client *Client, protoSession *sandboxv1.SandboxSession) *Session {
	session := &Session{client: client}
	session.Git = &Git{session: session}
	session.apply(protoSession)
	return session
}

func (s *Session) endpointHints() *dataPlaneEndpointHints {
	return &s.localDataPlaneHints
}

func newSessionFromCreate(client *Client, resp *sandboxv1.CreateSessionResponse) *Session {
	if resp == nil {
		return newSession(client, nil)
	}
	session := newSession(client, resp.GetSession())
	session.Warnings = sandboxWarningsFromProto(resp.GetWarnings())
	if client != nil && client.warningHandler != nil {
		for _, warning := range session.Warnings {
			client.warningHandler(warning)
		}
	}
	session.applyDataPlaneResponse(resp.GetDataPlaneEndpoint(), resp.GetCredential(), resp.GetRouteStatus())
	return session
}

func (s *Session) apply(protoSession *sandboxv1.SandboxSession) {
	if s == nil || protoSession == nil {
		return
	}

	s.ID = protoSession.Id
	s.Name = protoSession.Name
	s.State = sessionStateFromProto(protoSession.State)
	s.OwnerType = protoSession.OwnerType
	s.OwnerID = protoSession.OwnerId
	s.WorkspaceID = protoSession.WorkspaceId
	s.InboundEnabled = protoSession.InboundEnabled
	s.OutboundEnabled = protoSession.OutboundEnabled
	s.CPUCores = protoSession.CpuCores
	s.MemoryMB = protoSession.MemoryMb
	s.DiskSizeGB = protoSession.DiskSizeGb
	s.IdleTimeoutMinutes = protoSession.IdleTimeoutMinutes
	if protoSession.TimeoutAt != nil {
		s.TimeoutAt = protoSession.TimeoutAt.AsTime()
	}
	if protoSession.LastActivityAt != nil {
		s.LastActivityAt = protoSession.LastActivityAt.AsTime()
	}
	if protoSession.PausedAt != nil {
		s.PausedAt = protoSession.PausedAt.AsTime()
	}
	if protoSession.PauseSnapshotId != nil {
		s.PauseSnapshotID = protoSession.GetPauseSnapshotId()
	} else {
		s.PauseSnapshotID = ""
	}
	if protoSession.PauseRetention != nil {
		retention := protoSession.PauseRetention.AsDuration()
		s.PauseRetention = &retention
	} else {
		s.PauseRetention = nil
	}
	if protoSession.PauseExpiresAt != nil {
		expiresAt := protoSession.PauseExpiresAt.AsTime()
		s.PauseExpiresAt = &expiresAt
	} else {
		s.PauseExpiresAt = nil
	}
	s.Sticky = protoSession.Sticky
	s.LastResumeError = protoSession.LastResumeError
	s.TerminalError = protoSession.TerminalError
	s.RuntimeState = runtimeStateFromProto(protoSession.RuntimeState)
	s.RuntimeError = protoSession.GetRuntimeError()
	s.GuestControlDenied = protoSession.GetGuestControlDenied()
	s.ZeroDataRetention = protoSession.GetZeroDataRetention()
	s.BaseImageID = protoSession.GetBaseImageId()
	s.HasRuntimeSecrets = protoSession.GetHasRuntimeSecrets()
	s.SourceRegistryImageID = protoSession.GetSourceRegistryImageId()
	s.SourceSnapshotID = protoSession.GetSourceSnapshotId()
	s.SourceRegistryWorkspaceID = protoSession.GetSourceRegistryWorkspaceId()
	s.SourceRegistryRef = protoSession.GetSourceRegistryRef()
	s.SourceTemplateID = protoSession.GetSourceTemplateId()
	s.Metadata = cloneStringMap(protoSession.Metadata)
	s.Tags = append(s.Tags[:0], protoSession.Tags...)
	s.PauseSnapshot = snapshotFromProto(protoSession.PauseSnapshot)
	s.egress = egressPolicyFromProto(protoSession.GetEgress())
	s.egress.PolicyNames = append([]string(nil), protoSession.GetEgressPolicies()...)
	s.TailnetStatus = tailnetStatusFromProto(protoSession.GetTailnetStatus())
	s.NetworkMode = networkModeFromProto(protoSession.GetNetworkMode())
	s.NetworkRestrictionReason = networkRestrictionReasonFromProto(protoSession.GetNetworkRestrictionReason())
	s.VolumeMounts = s.VolumeMounts[:0]
	for _, attachment := range protoSession.VolumeAttachments {
		if attachment == nil {
			continue
		}
		s.VolumeMounts = append(s.VolumeMounts, VolumeMount{
			VolumeID:  attachment.VolumeId,
			MountPath: attachment.MountPath,
			ReadOnly:  attachment.Readonly,
			State:     attachment.State,
		})
	}
}

// IsReady returns true if the session can accept commands.
func (s SessionState) IsReady() bool {
	return s == SessionStateRunning
}

// IsTerminal returns true if the session has reached a final state.
func (s SessionState) IsTerminal() bool {
	return s == SessionStateTerminated || s == SessionStateTerminating
}

func sessionStateFromProto(state sandboxv1.SessionState) SessionState {
	switch state {
	case sandboxv1.SessionState_SESSION_STATE_CREATING:
		return SessionStateCreating
	case sandboxv1.SessionState_SESSION_STATE_RUNNING:
		return SessionStateRunning
	case sandboxv1.SessionState_SESSION_STATE_PAUSED:
		return SessionStatePaused
	case sandboxv1.SessionState_SESSION_STATE_USER_SHUTDOWN:
		return SessionStateUserShutdown
	case sandboxv1.SessionState_SESSION_STATE_PAUSING:
		return SessionStatePausing
	case sandboxv1.SessionState_SESSION_STATE_RESUMING:
		return SessionStateResuming
	case sandboxv1.SessionState_SESSION_STATE_TERMINATING:
		return SessionStateTerminating
	case sandboxv1.SessionState_SESSION_STATE_TERMINATED:
		return SessionStateTerminated
	default:
		return SessionStateUnspecified
	}
}

func wildcardStatusFromProto(status sandboxv1.WildcardStatus) WildcardStatus {
	switch status {
	case sandboxv1.WildcardStatus_WILDCARD_STATUS_PENDING:
		return WildcardStatusPending
	case sandboxv1.WildcardStatus_WILDCARD_STATUS_READY:
		return WildcardStatusReady
	case sandboxv1.WildcardStatus_WILDCARD_STATUS_FAILED:
		return WildcardStatusFailed
	case sandboxv1.WildcardStatus_WILDCARD_STATUS_DISABLED:
		return WildcardStatusDisabled
	default:
		return WildcardStatusUnspecified
	}
}

func networkModeFromProto(mode sandboxv1.SessionNetworkMode) NetworkMode {
	switch mode {
	case sandboxv1.SessionNetworkMode_SESSION_NETWORK_MODE_FULL:
		return NetworkModeFull
	case sandboxv1.SessionNetworkMode_SESSION_NETWORK_MODE_RESTRICTED:
		return NetworkModeRestricted
	default:
		return NetworkModeUnspecified
	}
}

func networkRestrictionReasonFromProto(reason sandboxv1.SessionNetworkRestrictionReason) NetworkRestrictionReason {
	if reason == sandboxv1.SessionNetworkRestrictionReason_SESSION_NETWORK_RESTRICTION_REASON_NEVER_PURCHASED {
		return NetworkRestrictionReasonNeverPurchased
	}
	return NetworkRestrictionReasonUnspecified
}

func runtimeStateFromProto(state sandboxv1.TemplateRuntimeState) RuntimeState {
	switch state {
	case sandboxv1.TemplateRuntimeState_TEMPLATE_RUNTIME_STATE_STARTING:
		return RuntimeStateStarting
	case sandboxv1.TemplateRuntimeState_TEMPLATE_RUNTIME_STATE_READY:
		return RuntimeStateReady
	case sandboxv1.TemplateRuntimeState_TEMPLATE_RUNTIME_STATE_FAILED:
		return RuntimeStateFailed
	case sandboxv1.TemplateRuntimeState_TEMPLATE_RUNTIME_STATE_STOPPED:
		return RuntimeStateStopped
	default:
		return RuntimeStateUnspecified
	}
}

func (s *Session) copyFrom(other *Session) {
	s.ID = other.ID
	s.Name = other.Name
	s.State = other.State
	s.OwnerType = other.OwnerType
	s.OwnerID = other.OwnerID
	s.InboundEnabled = other.InboundEnabled
	s.OutboundEnabled = other.OutboundEnabled
	s.CPUCores = other.CPUCores
	s.MemoryMB = other.MemoryMB
	s.DiskSizeGB = other.DiskSizeGB
	s.TimeoutAt = other.TimeoutAt
	s.IdleTimeoutMinutes = other.IdleTimeoutMinutes
	s.LastActivityAt = other.LastActivityAt
	s.PausedAt = other.PausedAt
	s.PauseSnapshotID = other.PauseSnapshotID
	s.PauseRetention = other.PauseRetention
	s.PauseExpiresAt = other.PauseExpiresAt
	s.Sticky = other.Sticky
	s.Metadata = other.Metadata
	s.Tags = other.Tags
	s.VolumeMounts = other.VolumeMounts
	s.PauseSnapshot = other.PauseSnapshot
	s.LastResumeError = other.LastResumeError
	s.TerminalError = other.TerminalError
	s.RuntimeState = other.RuntimeState
	s.RuntimeError = other.RuntimeError
	s.GuestControlDenied = other.GuestControlDenied
	s.ZeroDataRetention = other.ZeroDataRetention
	s.BaseImageID = other.BaseImageID
	s.HasRuntimeSecrets = other.HasRuntimeSecrets
	s.SourceRegistryImageID = other.SourceRegistryImageID
	s.SourceSnapshotID = other.SourceSnapshotID
	s.SourceRegistryWorkspaceID = other.SourceRegistryWorkspaceID
	s.SourceRegistryRef = other.SourceRegistryRef
	s.SourceTemplateID = other.SourceTemplateID
	s.TailnetStatus = other.TailnetStatus
	s.NetworkMode = other.NetworkMode
	s.NetworkRestrictionReason = other.NetworkRestrictionReason
	s.egress = other.egress
}

// Egress returns the session's outbound allowlist. Both lists are empty when the session is unrestricted.
func (s *Session) Egress() SessionEgressPolicy {
	if s == nil {
		return SessionEgressPolicy{}
	}
	return s.egress
}

func (s *Session) configureDataPlane(endpoint string, credential *sandboxv1.SessionCredential, fromHint bool) {
	if s == nil {
		return
	}
	endpoint = strings.TrimSpace(endpoint)
	if endpoint != "" && !fromHint {
		s.endpointHints().remember(endpoint)
	}
	s.dataPlaneMu.Lock()
	defer s.dataPlaneMu.Unlock()
	// A terminated session must not acquire a transport or a renewal loop.
	if s.dataPlaneClosed {
		return
	}
	if endpoint != "" && (s.dataPlaneEndpoint != endpoint || s.dataPlaneClient == nil) {
		httpClient, release, err := s.client.acquireDataPlaneHTTPClient(endpoint, 0)
		if err != nil {
			return
		}
		s.cancelRenewalLocked()
		if s.dataPlaneRelease != nil {
			s.dataPlaneRelease()
			s.dataPlaneRelease = nil
		}
		s.releaseDataPlaneLanesLocked()
		s.dataPlaneEndpoint = endpoint
		// The interceptor is bound to the endpoint this client targets.
		s.dataPlaneClient = sandboxv1connect.NewSandboxSessionDataPlaneServiceClient(
			httpClient,
			endpoint,
			s.client.dataPlaneClientOptions(s, endpoint)...,
		)
		s.dataPlaneRelease = release
		// An unbound credential is adopted here; one bound elsewhere is left
		// alone and the interceptor refuses to attach it.
		if s.dataPlaneCredential.reveal() != "" && s.dataPlaneCredentialEndpoint == "" {
			s.dataPlaneCredentialEndpoint = endpoint
		}
	}
	if endpoint != "" && s.dataPlaneEndpoint == endpoint {
		s.dataPlaneFromHint = fromHint
	}
	if credential != nil {
		s.setDataPlaneCredentialLocked(credential)
	}
}

func (s *Session) releaseDataPlaneLanesLocked() {
	for _, release := range s.dataPlaneLaneReleases {
		release()
	}
	s.dataPlaneLanes = nil
	s.dataPlaneLaneReleases = nil
}

// dataPlaneLaneClients returns the shared data-plane client followed by up to count-1 clients on their
// own connections to the same host.
func (s *Session) dataPlaneLaneClients(ctx context.Context, count int) ([]sandboxv1connect.SandboxSessionDataPlaneServiceClient, error) {
	primary, err := s.dataPlane(ctx)
	if err != nil {
		return nil, err
	}
	s.dataPlaneMu.Lock()
	defer s.dataPlaneMu.Unlock()
	if s.dataPlaneClosed || s.dataPlaneClient != primary || s.dataPlaneEndpoint == "" {
		return []sandboxv1connect.SandboxSessionDataPlaneServiceClient{primary}, nil
	}
	for len(s.dataPlaneLanes) < count-1 {
		httpClient, release, err := s.client.acquireDataPlaneHTTPClient(s.dataPlaneEndpoint, len(s.dataPlaneLanes)+1)
		if err != nil {
			break
		}
		s.dataPlaneLanes = append(s.dataPlaneLanes, sandboxv1connect.NewSandboxSessionDataPlaneServiceClient(
			httpClient,
			s.dataPlaneEndpoint,
			s.client.dataPlaneClientOptions(s, s.dataPlaneEndpoint)...,
		))
		s.dataPlaneLaneReleases = append(s.dataPlaneLaneReleases, release)
	}
	lanes := min(count-1, len(s.dataPlaneLanes))
	return append([]sandboxv1connect.SandboxSessionDataPlaneServiceClient{primary}, s.dataPlaneLanes[:lanes]...), nil
}

func (s *Session) applyDataPlaneResponse(
	endpoint string,
	credential *sandboxv1.SessionCredential,
	routeStatus sandboxv1.DataPlaneRouteStatus,
) {
	if routeStatus == sandboxv1.DataPlaneRouteStatus_DATA_PLANE_ROUTE_STATUS_FAILED {
		return
	}
	s.configureDataPlane(endpoint, credential, false)
	if routeStatus == sandboxv1.DataPlaneRouteStatus_DATA_PLANE_ROUTE_STATUS_VERIFIED {
		s.markCurrentDataPlaneVerified()
		return
	}
	s.startDataPlaneWarm()
}

// dataPlaneWarmTimeout bounds the detached connection warm; it never gates a caller.
const dataPlaneWarmTimeout = 10 * time.Second

const dataPlaneProbeHeader = "X-Tenki-Dataplane-Probe"
const dataPlaneProbeWarmup = "warmup"

// startDataPlaneWarm opens the connection once an endpoint is known so the first real op skips the handshake. The probe may be rejected for want of a credential; the pooled connection is the point, so it must not mark the client verified.
func (s *Session) startDataPlaneWarm() {
	s.dataPlaneMu.RLock()
	client := s.dataPlaneClient
	s.dataPlaneMu.RUnlock()
	if client == nil {
		return
	}
	s.dataPlaneWarmOnce.Do(func() {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), dataPlaneWarmTimeout)
			defer cancel()
			req := connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceStatRequest{
				Request: &sandboxv1.StatRequest{SessionId: s.ID, Path: "/home/tenki"},
			})
			req.Header().Set(dataPlaneProbeHeader, dataPlaneProbeWarmup)
			_, _ = client.Stat(ctx, req)
		}()
	})
}

func (s *Session) markCurrentDataPlaneVerified() {
	if s == nil {
		return
	}
	s.dataPlaneMu.RLock()
	client := s.dataPlaneClient
	s.dataPlaneMu.RUnlock()
	if client == nil {
		return
	}
	s.dataPlaneVerifiedMu.Lock()
	s.dataPlaneVerifiedClient = client
	s.dataPlaneVerifiedMu.Unlock()
}

func (s *Session) setDataPlaneCredentialLocked(credential *sandboxv1.SessionCredential) {
	if credential == nil || s.dataPlaneClosed {
		return
	}
	s.dataPlaneCredential = newSecret(strings.TrimSpace(credential.GetCredential()))
	s.runAsUserSupported = credential.GetRunAsUserSupported()
	s.fileUserSupported = credential.GetFileUserSupported()
	// The engine mints for the node currently serving the session.
	s.dataPlaneCredentialEndpoint = s.dataPlaneEndpoint
	if credential.GetExpiresAt() != nil {
		s.dataPlaneExpiresAt = credential.GetExpiresAt().AsTime()
	} else {
		s.dataPlaneExpiresAt = time.Time{}
	}
	s.restartCredentialRenewalLocked()
}

func (s *Session) restartCredentialRenewalLocked() {
	s.cancelRenewalLocked()
	s.renewalDones = slices.DeleteFunc(s.renewalDones, func(done chan struct{}) bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	})
	if s.dataPlaneClosed || s.dataPlaneCredential.reveal() == "" || s.dataPlaneExpiresAt.IsZero() {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s.renewalCancel = cancel
	s.renewalDones = append(s.renewalDones, done)
	go func() {
		defer close(done)
		s.credentialRenewalLoop(ctx)
	}()
}

// cancelRenewalLocked signals the running loop to stop. It does not wait: the
// loop takes dataPlaneMu, which the caller holds.
func (s *Session) cancelRenewalLocked() {
	if s.renewalCancel != nil {
		s.renewalCancel()
		s.renewalCancel = nil
	}
}

// drainRenewalLocked cancels the running loop and hands back the exit signals
// of every loop not yet waited for. The caller must release dataPlaneMu before
// waiting on them.
func (s *Session) drainRenewalLocked() []chan struct{} {
	s.cancelRenewalLocked()
	dones := s.renewalDones
	s.renewalDones = nil
	return dones
}

func waitRenewalStopped(dones []chan struct{}) {
	for _, done := range dones {
		<-done
	}
}

// closeDataPlane stops renewal for good: once it returns, no loop is running
// and no late response can start another one.
func (s *Session) closeDataPlane() {
	if s == nil {
		return
	}
	s.dataPlaneMu.Lock()
	s.dataPlaneClosed = true
	dones := s.drainRenewalLocked()
	s.dataPlaneMu.Unlock()
	waitRenewalStopped(dones)
}

func (s *Session) resetDataPlane() {
	if s == nil {
		return
	}
	s.endpointHints().clear()
	s.dataPlaneMu.Lock()
	dones := s.drainRenewalLocked()
	s.dataPlaneEndpoint = ""
	s.dataPlaneCredential = secret{}
	s.dataPlaneCredentialEndpoint = ""
	s.dataPlaneExpiresAt = time.Time{}
	s.dataPlaneClient = nil
	s.dataPlaneFromHint = false
	if s.dataPlaneRelease != nil {
		s.dataPlaneRelease()
		s.dataPlaneRelease = nil
	}
	s.releaseDataPlaneLanesLocked()
	s.dataPlaneMu.Unlock()

	s.dataPlaneVerifiedMu.Lock()
	s.dataPlaneVerifiedClient = nil
	s.dataPlaneVerifiedMu.Unlock()

	waitRenewalStopped(dones)
}

func (s *Session) dataPlane(ctx context.Context) (sandboxv1connect.SandboxSessionDataPlaneServiceClient, error) {
	return s.resolveDataPlane(ctx, true)
}

// runDataPlane is the Run transport-readiness boundary: its first response
// verifies serving, so probing with Stat first would duplicate the round trip.
func (s *Session) runDataPlane(ctx context.Context) (sandboxv1connect.SandboxSessionDataPlaneServiceClient, error) {
	return s.resolveDataPlane(ctx, false)
}

func (s *Session) resolveDataPlane(ctx context.Context, verifyServing bool) (sandboxv1connect.SandboxSessionDataPlaneServiceClient, error) {
	if s == nil || s.client == nil {
		return nil, errors.New("sandbox: nil session")
	}
	s.dataPlaneMu.RLock()
	if s.dataPlaneClosed {
		s.dataPlaneMu.RUnlock()
		return nil, errSessionHandleClosed
	}
	client := s.dataPlaneClient
	credential := s.dataPlaneCredential.reveal()
	credentialEndpoint := s.dataPlaneCredentialEndpoint
	expiresAt := s.dataPlaneExpiresAt
	endpoint := s.dataPlaneEndpoint
	s.dataPlaneMu.RUnlock()
	if (strings.TrimSpace(endpoint) == "" || client == nil) && credential != "" {
		if hint := s.endpointHints().current(); hint != "" {
			s.configureDataPlane(hint, nil, true)
			s.dataPlaneMu.RLock()
			client = s.dataPlaneClient
			endpoint = s.dataPlaneEndpoint
			credentialEndpoint = s.dataPlaneCredentialEndpoint
			s.dataPlaneMu.RUnlock()
		}
	}
	// Empty endpoint = CreateSession was called pre-provision; bootstrap via one
	// CreateSessionCredential resolution, then reuse its node-origin hint.
	if strings.TrimSpace(endpoint) == "" || client == nil {
		resolved, err := s.endpointHints().resolve(ctx, func() error {
			return s.renewDataPlaneCredential(ctx)
		})
		if err != nil {
			return nil, err
		}
		s.dataPlaneMu.RLock()
		client = s.dataPlaneClient
		s.dataPlaneMu.RUnlock()
		if client == nil {
			s.configureDataPlane(resolved, nil, true)
		}
		s.dataPlaneMu.RLock()
		client = s.dataPlaneClient
		endpoint = s.dataPlaneEndpoint
		s.dataPlaneMu.RUnlock()
		if strings.TrimSpace(endpoint) == "" || client == nil {
			return nil, errDataPlaneEndpointUnavailable
		}
		if verifyServing {
			if err := s.ensureDataPlaneServing(ctx, client); err != nil {
				return nil, err
			}
			client = s.currentDataPlaneClient(client)
		}
		return client, nil
	}
	// A credential bound to another endpoint was issued before the session moved to another host.
	if credential == "" || credentialEndpoint != endpoint || (!expiresAt.IsZero() && time.Until(expiresAt) <= 10*time.Millisecond) {
		if err := s.renewDataPlaneCredential(ctx); err != nil {
			return nil, err
		}
	}
	s.dataPlaneMu.RLock()
	client = s.dataPlaneClient
	s.dataPlaneMu.RUnlock()
	if verifyServing {
		if err := s.ensureDataPlaneServing(ctx, client); err != nil {
			return nil, err
		}
		client = s.currentDataPlaneClient(client)
	}
	return client, nil
}

// currentDataPlaneClient returns the session's client now, falling back to
// probed. A reauth during the readiness probe can relocate the session, so the
// caller must use the client for where it actually lives.
func (s *Session) currentDataPlaneClient(
	probed sandboxv1connect.SandboxSessionDataPlaneServiceClient,
) sandboxv1connect.SandboxSessionDataPlaneServiceClient {
	s.dataPlaneMu.RLock()
	defer s.dataPlaneMu.RUnlock()
	if s.dataPlaneClient != nil {
		return s.dataPlaneClient
	}
	return probed
}

func (s *Session) dataPlaneProvisioningPending(client sandboxv1connect.SandboxSessionDataPlaneServiceClient) bool {
	s.dataPlaneMu.RLock()
	current := s.dataPlaneClient
	s.dataPlaneMu.RUnlock()
	s.dataPlaneVerifiedMu.Lock()
	verified := s.dataPlaneVerifiedClient
	s.dataPlaneVerifiedMu.Unlock()
	return current == client && verified != client
}

func (s *Session) markDataPlaneVerified(client sandboxv1connect.SandboxSessionDataPlaneServiceClient) {
	s.dataPlaneMu.RLock()
	current := s.dataPlaneClient
	s.dataPlaneMu.RUnlock()
	if current != client {
		return
	}
	s.dataPlaneVerifiedMu.Lock()
	s.dataPlaneVerifiedClient = client
	s.dataPlaneVerifiedMu.Unlock()
}

func (s *Session) refreshHintedDataPlane(ctx context.Context, client sandboxv1connect.SandboxSessionDataPlaneServiceClient) error {
	s.dataPlaneMu.Lock()
	if s.dataPlaneClient != client || !s.dataPlaneFromHint {
		s.dataPlaneMu.Unlock()
		return nil
	}
	s.dataPlaneMu.Unlock()
	return s.renewDataPlaneCredential(ctx)
}

// ensureDataPlaneServing probes the per-session edge route once per client
// until it stops returning an edge-not-ready 404, then caches the verified
// client. The engine publishes the Edge route synchronously but Edge applies
// the config asynchronously after the admin API returns, so the endpoint can
// be handed to the SDK before the route serves; without this gate the first
// (especially concurrent) data-plane ops race the apply and fail with
// `unimplemented: HTTP status 404`. A 404 means the request never reached the
// node-agent, so the probe is side-effect-free. Holding dataPlaneProbeMu
// across the probe serializes cold-start callers behind a single probe; the
// verified client lives under its own mutex because the probe re-enters that
// state through the interceptor's reauth path.
func (s *Session) ensureDataPlaneServing(ctx context.Context, client sandboxv1connect.SandboxSessionDataPlaneServiceClient) error {
	if client == nil {
		return errDataPlaneEndpointUnavailable
	}
	s.dataPlaneProbeMu.Lock()
	defer s.dataPlaneProbeMu.Unlock()
	if s.dataPlaneVerifiedClientIs(client) {
		return nil
	}
	var lastErr error
	readyCtx, cancel := dataPlaneReadyContext(ctx, s.client.dataPlaneReadyTimeout)
	defer cancel()
	for attempt := 0; ; attempt++ {
		// A Stat inside the guest workdir is the cheapest unary probe; any response
		// other than edge-not-ready proves the route is serving.
		_, err := client.Stat(readyCtx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceStatRequest{
			Request: &sandboxv1.StatRequest{SessionId: s.ID, Path: "/home/tenki"},
		}))
		if !isEdgeNotReady(err) {
			// A reauth inside the probe can relocate the session, leaving this
			// client stale; markDataPlaneVerified drops it in that case.
			s.markDataPlaneVerified(client)
			return nil
		}
		lastErr = err
		if err := waitDataPlaneReadyBackoff(readyCtx, ctx, attempt, lastErr); err != nil {
			return err
		}
	}
}

// dataPlaneClientTargets reports whether the session's current data plane
// still points at endpoint.
func (s *Session) dataPlaneClientTargets(endpoint string) bool {
	if s == nil {
		return false
	}
	s.dataPlaneMu.RLock()
	defer s.dataPlaneMu.RUnlock()
	return s.dataPlaneEndpoint == endpoint
}

func (s *Session) dataPlaneVerifiedClientIs(client sandboxv1connect.SandboxSessionDataPlaneServiceClient) bool {
	s.dataPlaneVerifiedMu.Lock()
	defer s.dataPlaneVerifiedMu.Unlock()
	return s.dataPlaneVerifiedClient == client
}

// dataPlaneCredentialForEndpoint returns the credential only when it was minted
// for endpoint; a credential authorizes one session on one node.
func (s *Session) dataPlaneCredentialForEndpoint(endpoint string) (string, bool) {
	if s == nil {
		return "", false
	}
	s.dataPlaneMu.RLock()
	defer s.dataPlaneMu.RUnlock()
	if s.dataPlaneCredential.reveal() == "" {
		return "", true
	}
	if s.dataPlaneCredentialEndpoint != endpoint {
		return "", false
	}
	return s.dataPlaneCredential.reveal(), true
}

func (s *Session) currentDataPlaneCredential() string {
	if s == nil {
		return ""
	}
	s.dataPlaneMu.RLock()
	defer s.dataPlaneMu.RUnlock()
	return s.dataPlaneCredential.reveal()
}

func (s *Session) credentialRenewalLoop(ctx context.Context) {
	for {
		s.dataPlaneMu.RLock()
		expiresAt := s.dataPlaneExpiresAt
		s.dataPlaneMu.RUnlock()
		if expiresAt.IsZero() {
			return
		}
		wait := credentialRenewalDelay(time.Until(expiresAt))
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if err := s.renewDataPlaneCredential(ctx); err != nil {
			// Stop on fatal (non-recoverable) errors so a session terminated
			// elsewhere can't leave this goroutine and its data-plane transport
			// retrying forever; transient and not-yet-ready states stay retryable.
			var notReady *DataPlaneNotReadyError
			fatal := errors.Is(err, ErrSessionNotFound) ||
				errors.Is(err, ErrSessionTerminated) ||
				errors.Is(err, ErrSessionExpired) ||
				errors.Is(err, ErrUnauthorized) ||
				errors.Is(err, ErrPermissionDenied) ||
				isPausedSessionStateError(err) ||
				(errors.As(err, &notReady) && notReady.Terminal)
			if fatal {
				return
			}
			backoff := credentialRenewalBackoff(time.Until(expiresAt))
			timer = time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}

func credentialRenewalDelay(untilExpiry time.Duration) time.Duration {
	if untilExpiry <= 0 {
		return 0
	}
	delay := untilExpiry / 2
	if delay < 10*time.Millisecond {
		return 10 * time.Millisecond
	}
	return delay
}

func credentialRenewalBackoff(untilExpiry time.Duration) time.Duration {
	if untilExpiry > 0 && untilExpiry < time.Second {
		return 10 * time.Millisecond
	}
	return time.Second
}

// requireRunAsUser refuses a named user before anything runs when the session's host would ignore it. A credential
// minted before the session was placed says no, so it renews once before refusing.
func (s *Session) requireRunAsUser(ctx context.Context) error {
	return s.requireHostSupport(ctx, func() bool { return s.runAsUserSupported }, "run", errRunAsUserUnsupported)
}

// requireFileUser refuses a file call that names a user when the session's host would act on it as the session user.
func (s *Session) requireFileUser(ctx context.Context, user string) error {
	if user == "" {
		return nil
	}
	return s.requireHostSupport(ctx, func() bool { return s.fileUserSupported }, "file", errFileUserUnsupported)
}

// requireHostSupport renews a credential minted before placement once before refusing; supported runs under dataPlaneMu.
func (s *Session) requireHostSupport(ctx context.Context, supported func() bool, primitive, message string) error {
	ok, closed := s.hostSupportState(supported)
	if closed {
		return errSessionHandleClosed
	}
	if ok {
		return nil
	}
	if err := s.renewDataPlaneCredential(ctx); err != nil {
		return err
	}
	ok, closed = s.hostSupportState(supported)
	if closed {
		return errSessionHandleClosed
	}
	if !ok {
		return &CapabilityUnavailableError{Primitive: primitive, Message: message}
	}
	return nil
}

func (s *Session) hostSupportState(supported func() bool) (ok, closed bool) {
	s.dataPlaneMu.RLock()
	defer s.dataPlaneMu.RUnlock()
	return supported(), s.dataPlaneClosed
}

func (s *Session) renewDataPlaneCredential(ctx context.Context) error {
	if s == nil || s.client == nil {
		return errors.New("sandbox: nil session")
	}
	readyCtx, cancel := dataPlaneReadyContext(ctx, s.client.dataPlaneReadyTimeout)
	defer cancel()
	var lastErr error
	for attempt := 0; ; attempt++ {
		resp, err := s.client.sandbox.CreateSessionCredential(readyCtx, connect.NewRequest(&sandboxv1.CreateSessionCredentialRequest{
			SessionId: s.ID,
		}))
		if err != nil {
			mapped := mapError(err)
			lastErr = mapped
			if !isRetryableCredentialReadinessError(mapped) {
				return mapped
			}
		} else if resp == nil || resp.Msg == nil || resp.Msg.GetCredential() == nil {
			return errors.New("sandbox: missing session credential")
		} else {
			switch resp.Msg.GetRouteStatus() {
			case sandboxv1.DataPlaneRouteStatus_DATA_PLANE_ROUTE_STATUS_FAILED:
				return terminalDataPlaneNotReadyError(nil)
			case sandboxv1.DataPlaneRouteStatus_DATA_PLANE_ROUTE_STATUS_NOT_READY:
				if endpoint := strings.TrimSpace(resp.Msg.GetDataPlaneEndpoint()); endpoint != "" {
					s.applyDataPlaneResponse(endpoint, resp.Msg.GetCredential(), resp.Msg.GetRouteStatus())
					return nil
				}
				lastErr = dataPlaneNotReadyError(nil)
			default:
				if endpoint := strings.TrimSpace(resp.Msg.GetDataPlaneEndpoint()); endpoint != "" {
					s.applyDataPlaneResponse(endpoint, resp.Msg.GetCredential(), resp.Msg.GetRouteStatus())
					return nil
				}
				s.dataPlaneMu.Lock()
				s.setDataPlaneCredentialLocked(resp.Msg.GetCredential())
				s.dataPlaneMu.Unlock()
				return nil
			}
		}
		if err := waitDataPlaneReadyBackoff(readyCtx, ctx, attempt, lastErr); err != nil {
			return err
		}
	}
}

func waitDataPlaneReadyBackoff(readyCtx, parent context.Context, attempt int, lastErr error) error {
	timer := time.NewTimer(dataPlaneReadyBackoff(attempt))
	defer timer.Stop()
	select {
	case <-readyCtx.Done():
		if errors.Is(parent.Err(), context.Canceled) {
			return parent.Err()
		}
		return dataPlaneNotReadyError(lastErr)
	case <-timer.C:
		return nil
	}
}

func isRetryableCredentialReadinessError(err error) bool {
	if err == nil {
		return false
	}
	if IsDataPlaneNotReady(err) {
		return true
	}
	return errors.Is(err, ErrInvalidState) && !isPausedSessionStateError(err)
}

// reauthOnUnauthenticated re-mints the credential on an Unauthenticated reject and
// reports whether to retry once (safe: the op was rejected before it ran).
func (s *Session) reauthOnUnauthenticated(ctx context.Context, err error) bool {
	if err == nil || connect.CodeOf(err) != connect.CodeUnauthenticated {
		return false
	}
	return s.renewDataPlaneCredential(ctx) == nil
}

// WaitReady waits until the session reaches RUNNING or a terminal state.
func (s *Session) WaitReady(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	if err := s.waitReadyStream(ctx, timeout); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !isRetryableWaitStreamError(err) {
			return err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return err
		}
		return s.waitReadyPoll(ctx, remaining)
	}
	return nil
}

var errWaitStreamEnded = errors.New("readiness stream ended before session became ready")

// waitConnectionMarkers identify connection-level HTTP/2 failures that clients report under any code.
// Keep this list and waitTransportMarkers in sync with the TypeScript and Python SDKs.
var waitConnectionMarkers = []string{
	"refused_stream",
	"refused stream",
	"goaway",
	"too_many_pings",
	"enhance_your_calm",
}

// waitTransportMarkers identify HTTP/2 and proxy failures across connect-go, connect-node and grpc-core.
var waitTransportMarkers = []string{
	"http2:",
	"rst_stream",
	"stream reset",
	"stream error",
	"stream removed",
	"stream closed",
	"internal_error",
	"econnreset",
	"connection reset",
	"connection lost",
	"i/o timeout",
	"socket closed",
	"socket hang up",
	"unexpected eof",
	"missing status",
	"no grpc-status trailer",
	"incomplete envelope",
	"server closed",
	"transport closing",
	"timeout awaiting response headers",
	"upstream request timeout",
}

func isRetryableWaitStreamError(err error) bool {
	if errors.Is(err, errWaitStreamEnded) || connect.CodeOf(err) == connect.CodeUnimplemented {
		return true
	}
	return isTransientWaitError(err)
}

func isRetryableWaitPollError(err error) bool {
	return connect.CodeOf(err) == connect.CodeNotFound || isTransientWaitError(err)
}

// waitPollAttemptTimeout caps one GetSession so a stalled connection cannot consume the whole readiness budget.
var waitPollAttemptTimeout = 10 * time.Second

// isTransientWaitError reports whether a readiness RPC failed in transport; callers rule out their own cancellation first.
func isTransientWaitError(err error) bool {
	// Only RPC errors qualify: a terminal-state error may quote transport text from the server.
	var connectErr *connect.Error
	if !errors.As(err, &connectErr) {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, marker := range waitConnectionMarkers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	switch connectErr.Code() {
	case connect.CodeUnavailable, connect.CodeDeadlineExceeded:
		return true
	case connect.CodeInvalidArgument:
		// connect-go reports a stream cut by GOAWAY as an incomplete envelope.
		if !strings.Contains(msg, "protocol error") {
			return false
		}
	case connect.CodeInternal, connect.CodeAborted, connect.CodeUnknown, connect.CodeCanceled:
	default:
		return false
	}
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return true
	}
	for _, marker := range waitTransportMarkers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

func (s *Session) waitReadyStream(ctx context.Context, timeout time.Duration) error {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	stream, err := s.client.sandbox.WaitSession(waitCtx, connect.NewRequest(&sandboxv1.WaitSessionRequest{SessionId: s.ID}))
	if err != nil {
		return mapError(err)
	}
	defer func() { _ = stream.Close() }()

	for stream.Receive() {
		msg := stream.Msg()
		updated := newSession(s.client, msg.GetSession())
		s.copyFrom(updated)
		s.applyDataPlaneResponse(msg.GetDataPlaneEndpoint(), msg.GetCredential(), msg.GetRouteStatus())
		if s.State.IsReady() {
			return nil
		}
		if s.State.IsTerminal() {
			return s.terminalStateError()
		}
	}
	if err := stream.Err(); err != nil {
		return mapError(err)
	}
	if s.State.IsReady() {
		return nil
	}
	if s.State.IsTerminal() {
		return s.terminalStateError()
	}
	return fmt.Errorf("%w: %s", errWaitStreamEnded, s.ID)
}

func (s *Session) waitReadyPoll(ctx context.Context, timeout time.Duration) error {
	pollCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	attempt := 0
	var lastErr error
	for pollCtx.Err() == nil {
		attemptCtx, cancelAttempt := context.WithTimeout(pollCtx, waitPollAttemptTimeout)
		updated, err := s.client.Get(attemptCtx, s.ID)
		cancelAttempt()
		switch {
		case err == nil:
			s.copyFrom(updated)
			if s.State.IsReady() {
				return nil
			}
			if s.State.IsTerminal() {
				return s.terminalStateError()
			}
		case isRetryableWaitPollError(err):
			// Retry replica lag and transient RPC failures within the readiness budget.
			lastErr = err
		case ctx.Err() != nil:
			// The caller cancelled; reported after the loop.
		default:
			return err
		}
		select {
		case <-pollCtx.Done():
		case <-time.After(pollBackoff(attempt)):
		}
		attempt++
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if lastErr != nil {
		return fmt.Errorf("timeout waiting for session %s to become ready (last error: %v)", s.ID, lastErr)
	}
	return fmt.Errorf("timeout waiting for session %s to become ready", s.ID)
}

// resumeRevertGrace tolerates stale stopped-state reads (read-replica lag)
// right after Resume before WaitResumed has observed RESUMING from the server.
const resumeRevertGrace = 3 * time.Second

const pauseRevertGrace = 3 * time.Second

// WaitResumed waits until an in-flight resume reaches RUNNING or fails.
// Unlike WaitReady — which only treats TERMINATED/TERMINATING as terminal and
// would spin until timeout — a session that reverts from RESUMING back to a
// stopped state (PAUSED/USER_SHUTDOWN) returns ErrResumeFailed carrying the
// server-side last_resume_error.
func (s *Session) WaitResumed(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	start := time.Now()
	sawResuming := false
	pausedAt := s.PausedAt
	attempt := 0
	for time.Now().Before(deadline) {
		updated, err := s.client.Get(ctx, s.ID)
		if err != nil && connect.CodeOf(err) != connect.CodeNotFound && !errors.Is(err, ErrUnavailable) {
			return err
		}
		if err != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(pollBackoff(attempt)):
			}
			attempt++
			continue
		}
		s.copyFrom(updated)
		switch {
		case s.State.IsReady():
			return nil
		case s.State.IsTerminal():
			return s.terminalStateError()
		case s.State == SessionStateResuming:
			sawResuming = true
			if !s.PausedAt.IsZero() {
				pausedAt = s.PausedAt
			}
		case s.State == SessionStatePausing:
			// PAUSING only follows RUNNING, so a fresh read means the resume landed before a concurrent pause.
			if sawResuming || time.Since(start) > resumeRevertGrace {
				return nil
			}
		case s.State == SessionStatePaused || s.State == SessionStateUserShutdown:
			// A stopped state is settled once we saw RESUMING from the
			// server, or after the replica-lag grace window has passed.
			if sawResuming || time.Since(start) > resumeRevertGrace {
				// A landed resume clears paused_at and a later pause or shutdown sets a newer one; a revert or snapshot migration keeps it.
				if !pausedAt.IsZero() && s.LastResumeError == "" && !s.PausedAt.Equal(pausedAt) {
					return nil
				}
				return s.resumeFailedError()
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollBackoff(attempt)):
		}
		attempt++
	}
	return fmt.Errorf("%w: timeout waiting for session %s to resume; it may still be resuming, call WaitResumed to keep waiting", ErrResumeWaitTimeout, s.ID)
}

func (s *Session) resumeFailedError() error {
	if s != nil && strings.TrimSpace(s.LastResumeError) != "" {
		return fmt.Errorf("%w: session %s reverted to %s: %s", ErrResumeFailed, s.ID, s.State, s.LastResumeError)
	}
	return fmt.Errorf("%w: session %s reverted to %s", ErrResumeFailed, s.ID, s.State)
}

// A non-positive timeout waits until the context is canceled.
func (s *Session) WaitPaused(ctx context.Context, timeout time.Duration) error {
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	start := time.Now()
	sawPausing := false
	attempt := 0
	for deadline.IsZero() || time.Now().Before(deadline) {
		updated, err := s.client.Get(ctx, s.ID)
		if err != nil {
			// Tolerate replica lag and transient gateway failures; the server keeps pausing.
			if connect.CodeOf(err) == connect.CodeNotFound || errors.Is(err, ErrUnavailable) {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(pollBackoff(attempt)):
				}
				attempt++
				continue
			}
			return err
		}
		s.copyFrom(updated)
		switch {
		case s.State == SessionStatePaused:
			return nil
		case s.State.IsTerminal():
			return s.terminalStateError()
		case s.State == SessionStatePausing:
			sawPausing = true
		case s.State == SessionStateRunning:
			if sawPausing || time.Since(start) > pauseRevertGrace {
				return fmt.Errorf("%w: session %s reverted to %s", ErrPauseFailed, s.ID, s.State)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollBackoff(attempt)):
		}
		attempt++
	}
	return fmt.Errorf("timeout waiting for session %s to pause", s.ID)
}

func (s *Session) terminalStateError() error {
	if s != nil && strings.TrimSpace(s.TerminalError) != "" {
		return &SessionTerminatedError{Message: fmt.Sprintf("session entered terminal state: %s: %s", s.State, s.TerminalError)}
	}
	return &SessionTerminatedError{Message: fmt.Sprintf("session entered terminal state: %s", s.State)}
}

// Refresh re-fetches session state from the server.
func (s *Session) Refresh(ctx context.Context) error {
	updated, err := s.client.Get(ctx, s.ID)
	if err != nil {
		return err
	}
	s.copyFrom(updated)
	return nil
}

// CloseIfOpen terminates the session if it is not already terminated. Safe to call multiple times.
func (s *Session) CloseIfOpen(ctx context.Context) error {
	if s.State.IsTerminal() {
		return nil
	}
	return s.Close(ctx)
}

// Exec executes one command, waits for completion, and returns collected output.
// For incremental consumption, use Stream.
//
// Deprecated: use Session.Command(...).Exec instead.
func (s *Session) Exec(ctx context.Context, command string, opts ...ExecOption) (*Result, error) {
	cfg := defaultExecConfig()
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.applyExec(&cfg)
	}

	runHandle, err := s.Command(append([]string{command}, cfg.args...), RunOptions{
		Env:            cfg.env,
		Dir:            cfg.dir,
		Timeout:        cfg.timeout,
		MaxOutputBytes: cfg.maxOutputBytes,
		WithSecrets:    cfg.secrets,
		User:           cfg.user,
		Privileged:     cfg.privileged,
	}).Stream(ctx)
	var stream *Stream
	if err == nil {
		_ = runHandle.Stdin.Close()
		stream = streamFromRunHandle(runHandle)
	}
	if err != nil {
		return nil, err
	}

	outputs := make([]Output, 0, 8)
	stdoutCap, stderrCap := outputCap{limit: cfg.maxOutputBytes}, outputCap{limit: cfg.maxOutputBytes}
	for {
		output, err := stream.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if cfg.onOutput != nil {
			cfg.onOutput(output)
		}
		streamCap := &stdoutCap
		if output.IsStderr {
			streamCap = &stderrCap
		}
		if output.Data = streamCap.retain(output.Data); len(output.Data) > 0 {
			outputs = append(outputs, output)
		}
	}

	result, err := stream.Wait()
	if err != nil {
		return nil, err
	}
	result.Outputs = outputs
	result.StdoutTruncated, result.StderrTruncated = stdoutCap.truncated, stderrCap.truncated
	result.Stdout = nil
	result.Stderr = nil
	for _, output := range outputs {
		if output.IsStderr {
			result.Stderr = append(result.Stderr, output.Data...)
			continue
		}
		result.Stdout = append(result.Stdout, output.Data...)
	}
	return result, nil
}

// Stream starts a command immediately and returns incremental stdout/stderr output.
// Completion is reported separately through Wait. Stream rejects WithOnOutput;
// callers should consume chunks with Next instead.
//
// Deprecated: use Session.Command(...).Stream instead.
func (s *Session) Stream(ctx context.Context, command string, opts ...ExecOption) (*Stream, error) {
	cfg := defaultExecConfig()
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.applyExec(&cfg)
	}
	if cfg.onOutput != nil {
		return nil, errors.New("sandbox: Stream does not support WithOnOutput; use Exec with WithOnOutput instead")
	}
	runHandle, err := s.Command(append([]string{command}, cfg.args...), RunOptions{
		Env:            cfg.env,
		Dir:            cfg.dir,
		Timeout:        cfg.timeout,
		MaxOutputBytes: cfg.maxOutputBytes,
		WithSecrets:    cfg.secrets,
		User:           cfg.user,
		Privileged:     cfg.privileged,
	}).Stream(ctx)
	if err != nil {
		return nil, err
	}
	_ = runHandle.Stdin.Close()
	return streamFromRunHandle(runHandle), nil
}

// pauseWaitTimeout bounds how long Pause polls for PAUSED after the request is accepted.
const pauseWaitTimeout = 180 * time.Second

// Pause requests a pause and polls until the session is PAUSED, so the RPC is never held open.
// The paused state is deleted, even for sticky sessions, at PauseExpiresAt; take a snapshot while it runs to keep it longer.
func (s *Session) Pause(ctx context.Context) error {
	if err := s.pause(ctx, true); err != nil {
		return err
	}
	if s.State == SessionStatePaused {
		return nil
	}
	return s.WaitPaused(ctx, pauseWaitTimeout)
}

// PauseAsync requests a pause and returns once the server accepts it.
func (s *Session) PauseAsync(ctx context.Context) error {
	return s.pause(ctx, true)
}

func (s *Session) pause(ctx context.Context, async bool) error {
	resp, err := s.client.sandbox.PauseSession(ctx, connect.NewRequest(&sandboxv1.PauseSessionRequest{
		SessionId: s.ID,
		Async:     async,
	}))
	if err != nil {
		return mapError(err)
	}
	if resp != nil && resp.Msg != nil && resp.Msg.Session != nil {
		s.apply(resp.Msg.Session)
	}
	s.resetDataPlane()
	return nil
}

// Resume and ResumeAsync retry ErrUnavailable with backoff for up to resumeRetryBudget; vars so tests can shrink them.
var (
	resumeRetryBudget       = 60 * time.Second
	resumeRetryInitialDelay = time.Second
	resumeRetryMaxDelay     = 5 * time.Second
)

// Resume resumes a paused session and returns once it is RUNNING or the resume fails.
// Calling it while a resume is in flight joins that resume.
// If ctx's deadline passes first it returns ErrResumeWaitTimeout; the resume may still land.
// A transient ErrUnavailable rejection, such as a paused source still being torn down, is retried for up to 60s.
func (s *Session) Resume(ctx context.Context) error {
	return s.resume(ctx, false)
}

// ResumeAsync requests a resume and returns once the server accepts it; use WaitResumed to observe RUNNING.
func (s *Session) ResumeAsync(ctx context.Context) error {
	return s.resume(ctx, true)
}

func (s *Session) resume(ctx context.Context, async bool) error {
	deadline := time.Now().Add(resumeRetryBudget)
	delay := resumeRetryInitialDelay
	for {
		resp, err := s.client.sandbox.ResumeSession(ctx, connect.NewRequest(&sandboxv1.ResumeSessionRequest{
			SessionId: s.ID,
			Async:     async,
		}))
		if err == nil {
			if resp != nil && resp.Msg != nil && resp.Msg.Session != nil {
				s.apply(resp.Msg.Session)
			}
			s.resetDataPlane()
			return nil
		}
		// The deadline ends the wait for RUNNING, not necessarily the resume.
		if !async && connect.CodeOf(err) == connect.CodeDeadlineExceeded {
			return fmt.Errorf("%w: session %s did not resume before the deadline; it may still be resuming, call WaitResumed to keep waiting: %w", ErrResumeWaitTimeout, s.ID, err)
		}
		err = mapError(err)
		remaining := time.Until(deadline)
		if !errors.Is(err, ErrUnavailable) || remaining <= 0 {
			return err
		}
		timer := time.NewTimer(min(delay, remaining))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(2*delay, resumeRetryMaxDelay)
	}
}

// SnapshotOptions configures Session.Snapshot.
type SnapshotOptions struct {
	// Name labels the snapshot; empty leaves it unnamed.
	Name string
	// NoWait returns the snapshot once the create is accepted, still CREATING, instead of waiting until it is READY.
	NoWait bool
	// WaitTimeout bounds the wait for READY; zero or negative uses DefaultSnapshotCreateTimeout.
	WaitTimeout time.Duration
}

// Snapshot creates a snapshot of this session and, unless NoWait is set, waits until it is READY.
func (s *Session) Snapshot(ctx context.Context, opts SnapshotOptions) (*Snapshot, error) {
	if opts.NoWait {
		return s.client.CreateSnapshotAsync(ctx, s.ID, opts.Name, nil)
	}
	timeout := opts.WaitTimeout
	if timeout <= 0 {
		timeout = DefaultSnapshotCreateTimeout
	}
	return s.client.CreateSnapshotAndWait(ctx, s.ID, opts.Name, nil, timeout)
}

// ForkOptions configures Session.Fork.
type ForkOptions struct {
	// Count is subject to the workspace fork limit, which defaults to 10; zero means 1.
	Count int32
	// NamePrefix names the children <prefix>-1 .. <prefix>-N; empty derives it from this session's name.
	NamePrefix string
	// Wait holds the call until every child is RUNNING or terminal.
	Wait bool
}

// Fork snapshots this RUNNING session and starts children that continue from its memory and disk
// while it keeps running. A failure after the snapshot exists returns *ForkFailedError.
func (s *Session) Fork(ctx context.Context, opts ForkOptions) ([]*Session, error) {
	resp, err := s.client.sandbox.ForkSession(ctx, connect.NewRequest(&sandboxv1.ForkSessionRequest{
		SessionId:  s.ID,
		Count:      opts.Count,
		NamePrefix: opts.NamePrefix,
		Wait:       opts.Wait,
	}))
	if err != nil {
		return nil, mapForkError(s.client, err)
	}
	return forkChildren(s.client, resp.Msg), nil
}

func forkChildren(client *Client, resp *sandboxv1.ForkSessionResponse) []*Session {
	children := make([]*Session, 0, len(resp.GetSessions()))
	for _, child := range resp.GetSessions() {
		children = append(children, newSession(client, child))
	}
	return children
}

func mapForkError(client *Client, err error) error {
	mapped := mapError(err)
	var connectErr *connect.Error
	if !errors.As(err, &connectErr) {
		return mapped
	}
	for _, rawDetail := range connectErr.Details() {
		detail, detailErr := rawDetail.Value()
		if partial, ok := detail.(*sandboxv1.ForkSessionResponse); detailErr == nil && ok {
			return &ForkFailedError{SnapshotID: partial.GetSnapshotId(), Sessions: forkChildren(client, partial), Err: mapped}
		}
	}
	return mapped
}

// Release permanently frees this handle's local data plane without terminating the sandbox.
func (s *Session) Release() {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	s.released = true
	s.closeDataPlane()
	s.resetDataPlane()
}

// Close terminates this session. It is idempotent and safe to call
// concurrently: the first successful call terminates, and every later one is a
// no-op. A call that fails leaves the session closeable again, so a caller can
// retry after a cancelled context or a transport error.
func (s *Session) Close(ctx context.Context) error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closeDone {
		return nil
	}
	// Waits for the renewal loop to be gone and latches the data plane shut.
	s.closeDataPlane()
	resp, err := s.client.sandbox.TerminateSession(ctx, connect.NewRequest(&sandboxv1.TerminateSessionRequest{
		SessionId: s.ID,
	}))
	s.resetDataPlane()
	if err != nil {
		s.dataPlaneMu.Lock()
		s.dataPlaneClosed = s.released
		s.dataPlaneMu.Unlock()
		return mapError(err)
	}
	s.closeDone = true
	if resp == nil || resp.Msg == nil {
		return nil
	}
	s.apply(resp.Msg.Session)
	return nil
}

// Extend extends this session timeout by additional duration.
func (s *Session) Extend(ctx context.Context, additional time.Duration) error {
	resp, err := s.client.sandbox.ExtendSession(ctx, connect.NewRequest(&sandboxv1.ExtendSessionRequest{
		SessionId:          s.ID,
		AdditionalDuration: durationpb.New(additional),
	}))
	if err != nil {
		return mapError(err)
	}
	if resp == nil || resp.Msg == nil {
		return nil
	}
	s.apply(resp.Msg.Session)
	return nil
}

// WriteFile writes content into a file inside the session; content above 32 MiB goes over WriteFileStream.
func (s *Session) WriteFile(ctx context.Context, path string, data []byte, opts ...FileOption) error {
	user := newFileConfig(opts).user
	if err := s.requireFileUser(ctx, user); err != nil {
		return err
	}
	if len(data) > maxUnaryFileBytes {
		mode, parallel, err := s.largeWriteTarget(ctx, path, user)
		if err != nil {
			return err
		}
		// Only a server that advertises parts may get them: an older one writes each part as the whole file.
		// Parallel parts do not carry a user yet, so a named user streams the file in one piece.
		if parallel && !s.parallelWritesUnavailable.Load() && user == "" {
			outcome, err := s.writeFileParallel(ctx, path, data, mode)
			if err != nil {
				return err
			}
			if outcome == parallelWriteDone {
				return nil
			}
			if outcome == parallelWriteUnsupported {
				s.parallelWritesUnavailable.Store(true)
			}
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		w, err := s.WriteStream(ctx, path, WriteStreamOptions{Mode: mode, Truncate: true, User: user})
		if err != nil {
			return err
		}
		if _, err := w.Write(data); err != nil {
			cancel()
			_ = w.Close()
			return err
		}
		return w.Close()
	}
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return err
	}
	resp, err := dp.WriteFile(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceWriteFileRequest{Request: &sandboxv1.WriteFileRequest{
		SessionId: s.ID,
		Path:      path,
		Content:   data,
		User:      user,
	}}))
	if err != nil {
		return mapWriteError(err)
	}
	if written := resp.Msg.GetResponse().GetSizeBytes(); written != int64(len(data)) {
		return incompleteWriteError(path, int64(len(data)), written)
	}
	return nil
}

// ReadFile reads file content from inside the session; files above 32 MiB are read over ReadFileStream.
func (s *Session) ReadFile(ctx context.Context, path string, opts ...FileOption) ([]byte, error) {
	user := newFileConfig(opts).user
	if err := s.requireFileUser(ctx, user); err != nil {
		return nil, err
	}
	dp, err := s.dataPlane(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := dp.ReadFile(ctx, connect.NewRequest(&sandboxv1.SandboxSessionDataPlaneServiceReadFileRequest{Request: &sandboxv1.ReadFileRequest{
		SessionId: s.ID,
		Path:      path,
		User:      user,
	}}))
	if err != nil {
		mapped := mapError(err)
		var tooLarge *FileTooLargeError
		if !errors.As(mapped, &tooLarge) {
			return nil, mapped
		}
		if size := tooLarge.SizeBytes; size > 0 && size <= parallelReadMaxBytes && user == "" {
			if data, ok, err := s.readFileParallel(ctx, path, size); err != nil || ok {
				return data, err
			}
		}
		r, streamErr := s.ReadFileStream(ctx, path, opts...)
		if streamErr != nil {
			return nil, streamErr
		}
		defer func() { _ = r.Close() }()
		return io.ReadAll(r)
	}
	return append([]byte(nil), resp.Msg.GetResponse().GetContent()...), nil
}

// ExposePort publishes a guest port through the preview gateway.
func (s *Session) ExposePort(ctx context.Context, port int32, opts ...ExposePortOption) (*ExposedPort, error) {
	cfg := defaultExposeConfig()
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.applyExpose(&cfg)
	}

	req := &sandboxv1.ExposePortRequest{
		SessionId: s.ID,
		Port:      port,
	}
	if cfg.expiresAt != nil {
		req.ExpiresAt = timestamppb.New(*cfg.expiresAt)
	}
	if cfg.slug != "" {
		req.Slug = &cfg.slug
	}

	resp, err := s.client.sandbox.ExposePort(ctx, connect.NewRequest(req)) //nolint:staticcheck // Preserve the legacy RPC contract.
	if err != nil {
		return nil, mapError(err)
	}

	if resp == nil || resp.Msg == nil {
		return &ExposedPort{Port: port}, nil
	}

	return &ExposedPort{
		Port:                 resp.Msg.Port,
		PreviewURL:           resp.Msg.PreviewUrl,
		ExpiresAt:            protoTimestampPtr(resp.Msg.ExpiresAt),
		PreviewURLID:         resp.Msg.GetPreviewUrlId(),
		Slug:                 resp.Msg.GetSlug(),
		Wildcard:             resp.Msg.GetWildcard(),
		WildcardStatus:       wildcardStatusFromProto(resp.Msg.GetWildcardStatus()),
		WildcardStatusReason: resp.Msg.GetWildcardStatusReason(),
	}, nil
}

// UnexposePort removes one preview port mapping.
func (s *Session) UnexposePort(ctx context.Context, port int32) error {
	//nolint:staticcheck // Preserve the legacy RPC contract.
	_, err := s.client.sandbox.UnexposePort(ctx, connect.NewRequest(&sandboxv1.UnexposePortRequest{
		SessionId: s.ID,
		Port:      port,
	}))
	return mapError(err)
}

// ListExposedPorts returns all exposed ports for this session.
func (s *Session) ListExposedPorts(ctx context.Context) ([]ExposedPort, error) {
	//nolint:staticcheck // Preserve the legacy RPC contract.
	resp, err := s.client.sandbox.ListExposedPorts(ctx, connect.NewRequest(&sandboxv1.ListExposedPortsRequest{
		SessionId: s.ID,
	}))
	if err != nil {
		return nil, mapError(err)
	}
	if resp == nil || resp.Msg == nil {
		return []ExposedPort{}, nil
	}

	ports := make([]ExposedPort, 0, len(resp.Msg.Ports))
	for _, p := range resp.Msg.Ports {
		if p == nil {
			continue
		}
		ports = append(ports, ExposedPort{
			Port:                 p.Port,
			PreviewURL:           p.PreviewUrl,
			ExpiresAt:            protoTimestampPtr(p.ExpiresAt),
			PreviewURLID:         p.GetPreviewUrlId(),
			Slug:                 p.GetSlug(),
			Wildcard:             p.GetWildcard(),
			WildcardStatus:       wildcardStatusFromProto(p.GetWildcardStatus()),
			WildcardStatusReason: p.GetWildcardStatusReason(),
		})
	}
	return ports, nil
}

func protoTimestampPtr(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}
	t := ts.AsTime()
	return &t
}

// UpdateSSHAuthorizedKeys replaces authorized SSH keys for this session.
func (s *Session) UpdateSSHAuthorizedKeys(ctx context.Context, keys []string) error {
	_, err := s.client.sandbox.UpdateSSHAuthorizedKeys(ctx, connect.NewRequest(&sandboxv1.UpdateSSHAuthorizedKeysRequest{
		SessionId:         s.ID,
		SshAuthorizedKeys: append([]string(nil), keys...),
	}))
	return mapError(err)
}

// SecretVersion names one secret binding of a session and the version it now carries.
type SecretVersion struct {
	SecretName     string
	Version        uint32
	EnvironmentKey string
	FilePath       string
}

// SecretsRefresh reports what RefreshSecrets delivered.
type SecretsRefresh struct {
	Changed    bool
	Versions   []SecretVersion
	WorkflowID string
}

// SetInjectionCredential creates or rotates a session injection credential.
func (s *Session) SetInjectionCredential(ctx context.Context, input InjectionCredentialInput, expectedRevision *uint32) (InjectionCredentialMetadata, error) {
	resp, err := s.client.sandbox.SetSessionInjectionCredential(ctx, connect.NewRequest(&sandboxv1.SetSessionInjectionCredentialRequest{SessionId: s.ID, Credential: input.toProto(), ExpectedRevision: expectedRevision}))
	if err != nil {
		return InjectionCredentialMetadata{}, safeInjectionError(err, s.client)
	}
	return injectionMetadata(resp.Msg.GetCredential()), nil
}

// RevokeInjectionCredential revokes a session injection credential by name.
func (s *Session) RevokeInjectionCredential(ctx context.Context, name string, expectedRevision *uint32) (InjectionCredentialMetadata, error) {
	resp, err := s.client.sandbox.RevokeSessionInjectionCredential(ctx, connect.NewRequest(&sandboxv1.RevokeSessionInjectionCredentialRequest{SessionId: s.ID, Name: name, ExpectedRevision: expectedRevision}))
	if err != nil {
		return InjectionCredentialMetadata{}, safeInjectionError(err, s.client)
	}
	return injectionMetadata(resp.Msg.GetCredential()), nil
}

// RefreshSecrets re-delivers the session's secret bindings at the workspace's current versions
// and restarts its managed runtime. Processes started before the refresh keep their old values.
func (s *Session) RefreshSecrets(ctx context.Context) (*SecretsRefresh, error) {
	resp, err := s.client.sandbox.RefreshSessionSecrets(ctx, connect.NewRequest(&sandboxv1.RefreshSessionSecretsRequest{SessionId: s.ID}))
	if err != nil {
		return nil, mapError(err)
	}
	refresh := &SecretsRefresh{Changed: resp.Msg.GetChanged(), WorkflowID: resp.Msg.GetWorkflowId()}
	for _, version := range resp.Msg.GetVersions() {
		refresh.Versions = append(refresh.Versions, SecretVersion{
			SecretName: version.GetSecretName(), Version: version.GetVersion(),
			EnvironmentKey: version.GetEnvironmentKey(), FilePath: version.GetFilePath(),
		})
	}
	return refresh, nil
}

// Update applies mutable session fields.
func (s *Session) Update(ctx context.Context, opts ...UpdateSessionOption) error {
	cfg := updateSessionConfig{}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.applyUpdateSession(&cfg)
	}
	if cfg.maxDuration != nil && *cfg.maxDuration <= 0 {
		return errors.New("sandbox: max duration must be positive")
	}
	if cfg.maxDuration != nil && cfg.sticky == nil {
		return errors.New("sandbox: sticky must be set when max duration is provided")
	}

	req := &sandboxv1.UpdateSessionRequest{SessionId: s.ID}
	if cfg.name != nil {
		req.Name = cfg.name
	}
	if cfg.tagsSet {
		if len(cfg.tags) == 0 {
			req.ClearTags = true
		} else {
			req.Tags = append([]string(nil), cfg.tags...)
		}
	}
	if cfg.sticky != nil {
		req.Sticky = cfg.sticky
	}
	if cfg.maxDuration != nil {
		req.MaxDuration = durationpb.New(*cfg.maxDuration)
	}

	resp, err := s.client.sandbox.UpdateSession(ctx, connect.NewRequest(req))
	if err != nil {
		return mapError(err)
	}
	if resp != nil && resp.Msg != nil && resp.Msg.Session != nil {
		s.apply(resp.Msg.Session)
	}
	if resp != nil && resp.Msg != nil {
		s.Warnings = sandboxWarningsFromProto(resp.Msg.GetWarnings())
		if s.client.warningHandler != nil {
			for _, warning := range s.Warnings {
				s.client.warningHandler(warning)
			}
		}
	}
	return nil
}

// UpdateTags replaces tags for this session.
func (s *Session) UpdateTags(ctx context.Context, tags ...string) error {
	return s.Update(ctx, WithTags(tags...))
}

// AttachVolume hot-attaches one persistent volume to the running session.
func (s *Session) AttachVolume(ctx context.Context, volumeID string, mountPath string, opts ...VolumeOption) error {
	cfg := volumeConfig{}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.applyVolume(&cfg)
	}

	resp, err := s.client.sandbox.AttachVolume(ctx, connect.NewRequest(&sandboxv1.AttachVolumeRequest{
		SessionId: s.ID,
		Volume: &sandboxv1.VolumeMount{
			VolumeId:  volumeID,
			MountPath: mountPath,
			Readonly:  cfg.readonly,
		},
	}))
	if err != nil {
		return mapError(err)
	}
	if resp != nil && resp.Msg != nil && resp.Msg.Attachment != nil {
		s.VolumeMounts = append(s.VolumeMounts, VolumeMount{
			VolumeID:  resp.Msg.Attachment.VolumeId,
			MountPath: resp.Msg.Attachment.MountPath,
			ReadOnly:  resp.Msg.Attachment.Readonly,
		})
	}
	return nil
}

// DetachVolume detaches one persistent volume from the session. With WithForceDetach it does not
// need the guest's consent to unmount the volume. A pending sync back is never skipped; the call
// fails with ErrVolumeSyncPending until the upload finishes or an operator recovers the volume.
func (s *Session) DetachVolume(ctx context.Context, volumeID string, opts ...DetachVolumeOption) error {
	cfg := defaultDetachVolumeConfig()
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.applyDetachVolume(&cfg)
	}

	_, err := s.client.sandbox.DetachVolume(ctx, connect.NewRequest(&sandboxv1.DetachVolumeRequest{
		SessionId:   s.ID,
		VolumeId:    volumeID,
		ForceDetach: cfg.force,
	}))
	if err != nil {
		return mapError(err)
	}
	if cfg.waitTimeout > 0 {
		if err := s.waitVolumeDetached(ctx, volumeID, cfg.waitTimeout); err != nil {
			return err
		}
	}

	filtered := s.VolumeMounts[:0]
	for _, volume := range s.VolumeMounts {
		if volume.VolumeID == volumeID {
			continue
		}
		filtered = append(filtered, volume)
	}
	s.VolumeMounts = filtered
	return nil
}

func (s *Session) waitVolumeDetached(ctx context.Context, volumeID string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	attempt := 0
	for time.Now().Before(deadline) {
		updated, err := s.client.Get(ctx, s.ID)
		if err != nil {
			return err
		}
		s.copyFrom(updated)
		if s.isVolumeDetached(volumeID) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollBackoff(attempt)):
		}
		attempt++
	}
	return fmt.Errorf("timeout waiting for volume %s to detach from session %s", volumeID, s.ID)
}

func (s *Session) isVolumeDetached(volumeID string) bool {
	for _, volume := range s.VolumeMounts {
		if volume.VolumeID != volumeID {
			continue
		}
		if volume.State != volumeAttachmentStateDetached {
			return false
		}
	}
	// A missing attachment is detached because the engine may stop returning it.
	return true
}

// RotateGitHubToken updates API then Git credentials sequentially; errors identify partial completion.
func (s *Session) RotateGitHubToken(ctx context.Context, token string) error {
	inputs, err := githubInjectionCredentials(token)
	if err != nil {
		return err
	}
	for i, input := range inputs {
		if _, err := s.SetInjectionCredential(ctx, input, nil); err != nil {
			if i > 0 {
				return fmt.Errorf("rotate %s failed (%s already rotated): %w", input.Name, inputs[0].Name, err)
			}
			return fmt.Errorf("rotate %s failed: %w", input.Name, err)
		}
	}
	return nil
}

func publicEgressToProto(policy *PublicEgress) *sandboxv1.PublicEgress {
	if policy == nil {
		return nil
	}
	return &sandboxv1.PublicEgress{TcpPorts: append([]uint32(nil), policy.TCPPorts...), UdpPorts: append([]uint32(nil), policy.UDPPorts...)}
}
func publicEgressFromProto(policy *sandboxv1.PublicEgress) *PublicEgress {
	if policy == nil {
		return nil
	}
	return &PublicEgress{TCPPorts: append([]uint32(nil), policy.GetTcpPorts()...), UDPPorts: append([]uint32(nil), policy.GetUdpPorts()...)}
}

func publicEgressAcknowledged(requested, actual *PublicEgress) bool {
	if requested == nil {
		return true
	}
	if actual == nil {
		return false
	}
	for _, port := range actual.TCPPorts {
		if !slices.Contains(requested.TCPPorts, port) {
			return false
		}
	}
	for _, port := range actual.UDPPorts {
		if !slices.Contains(requested.UDPPorts, port) {
			return false
		}
	}
	return true
}

// Cost returns what this session has cost so far.
func (s *Session) Cost(ctx context.Context) (*SessionCost, error) {
	return s.client.GetSessionCost(ctx, s.ID)
}
