package sandbox

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"go.luxor.ai/sandbox/internal/clientinfo"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
	"go.luxor.ai/sandbox/internal/sdkmeta"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	headerAuthorization    = "Authorization"
	defaultCreateOwnerType = "SERVICE"
	defaultCreateOwnerID   = "self"
)

// Client is an idiomatic wrapper over SandboxService Connect client.
type Client struct {
	authToken      secret
	baseURL        string
	gatewayAddress string
	// gatewayAddressExplicit is true when the operator pinned the
	// gatewayAddress via WithGatewayAddress / LUXOR_SANDBOX_GATEWAY_URL /
	// config. When false (i.e. we fell back to deriveGatewayAddress), the
	// SSH method will first try to discover the SSH WS bridge URL by
	// calling engine.ListActiveSSHGateways, which lets staging/prod
	// announce the Edge-fronted bridge without operator-side config
	// edits. Cached gateway address survives across SSH calls.
	gatewayAddressExplicit bool
	httpClient             *http.Client
	connectOpts            []connect.ClientOption
	dataPlaneReadyTimeout  time.Duration
	sandbox                sandboxv1connect.SandboxServiceClient
	sshGateway             sandboxv1connect.SSHGatewayClientServiceClient
	warningHandler         WarningHandler
	dataPlanePoolMu        sync.Mutex
	dataPlanePool          map[string]*sharedDataPlaneHTTPClient
}

var (
	// ErrMissingAuthToken is returned when no auth token is provided via WithAuthToken or env vars.
	ErrMissingAuthToken = errors.New("sandbox: missing auth token - set LUXOR_AUTH_TOKEN or LUXOR_API_KEY (or TENKI_AUTH_TOKEN or TENKI_API_KEY) or use WithAuthToken")
	// ErrInvalidAuthToken is returned when a nonempty auth token does not start with "lx_" or "tk_".
	ErrInvalidAuthToken = errors.New("sandbox: invalid auth token - API keys and service tokens must start with lx_ or tk_")
)

// New creates a new sandbox SDK client.
//
// Auth token resolution: WithAuthToken option > LUXOR_AUTH_TOKEN > LUXOR_API_KEY > TENKI_AUTH_TOKEN > TENKI_API_KEY > error.
// Base URL resolution: WithBaseURL option > LUXOR_API_ENDPOINT > LUXOR_API_URL > TENKI_API_ENDPOINT > TENKI_API_URL > https://api.luxor.ai.
// Gateway URL resolution: WithGatewayAddress option > LUXOR_SANDBOX_GATEWAY_URL > TENKI_SANDBOX_GATEWAY_URL > derived from base URL.
func New(opts ...Option) (*Client, error) {
	cfg := defaultClientConfig()

	// Apply env var fallbacks before options.
	if envURL := sdkmeta.Getenv(sdkmeta.BaseURLEnvs); envURL != "" {
		cfg.baseURL = envURL
	}
	if envGatewayURL := sdkmeta.Getenv(sdkmeta.GatewayURLEnvs); envGatewayURL != "" {
		cfg.gatewayAddress = envGatewayURL
	}
	if envKey := sdkmeta.Getenv(sdkmeta.AuthTokenEnvs); envKey != "" {
		cfg.authToken = envKey
	}

	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.apply(&cfg)
	}

	authToken := strings.TrimSpace(cfg.authToken)
	if authToken == "" {
		return nil, ErrMissingAuthToken
	}
	if !sdkmeta.HasAPIKeyPrefix(authToken) {
		return nil, ErrInvalidAuthToken
	}
	cfg.authToken = authToken
	gatewayAddressExplicit := strings.TrimSpace(cfg.gatewayAddress) != ""
	if !gatewayAddressExplicit {
		cfg.gatewayAddress = deriveGatewayAddress(cfg.baseURL)
	}

	prewarmControlPlane := cfg.httpClient == nil
	if cfg.httpClient == nil {
		cfg.httpClient = &http.Client{Timeout: cfg.httpTimeout, Transport: newHTTP2Transport(cfg.baseURL)}
	}

	interceptor := &authInterceptor{authToken: newSecret(cfg.authToken)}

	connectOpts := append(
		[]connect.ClientOption{connect.WithInterceptors(interceptor), connect.WithGRPC()},
		cfg.connectOpts...,
	)

	sandboxClient := sandboxv1connect.NewSandboxServiceClient(cfg.httpClient, cfg.baseURL, connectOpts...)
	sshGatewayClient := sandboxv1connect.NewSSHGatewayClientServiceClient(cfg.httpClient, cfg.baseURL, connectOpts...)

	client := &Client{
		authToken:              newSecret(cfg.authToken),
		baseURL:                cfg.baseURL,
		gatewayAddress:         cfg.gatewayAddress,
		gatewayAddressExplicit: gatewayAddressExplicit,
		httpClient:             cfg.httpClient,
		connectOpts:            append([]connect.ClientOption(nil), cfg.connectOpts...),
		dataPlaneReadyTimeout:  cfg.dataPlaneReadyTimeout,
		sandbox:                sandboxClient,
		sshGateway:             sshGatewayClient,
		warningHandler:         cfg.warningHandler,
	}
	if prewarmControlPlane {
		go prewarmControlPlaneConnection(cfg.httpClient, cfg.baseURL)
	}
	return client, nil
}

func prewarmControlPlaneConnection(httpClient *http.Client, baseURL string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, baseURL, nil)
	if err != nil {
		return
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return
	}
	_ = resp.Body.Close()
}

// RegistryCredentials returns the client for workspace registry credentials.
func (c *Client) RegistryCredentials() *RegistryCredentialClient {
	return &RegistryCredentialClient{client: c}
}

// Close closes idle HTTP connections held by the underlying transport.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.closeDataPlaneHTTPClients()
	if c.httpClient == nil || c.httpClient.Transport == nil {
		return nil
	}

	if transport, ok := c.httpClient.Transport.(interface{ CloseIdleConnections() }); ok {
		transport.CloseIdleConnections()
	}

	return nil
}

// Create creates a sandbox session and returns an SDK Session wrapper.
// CPU is 1-128 cores and memory 256-524288 MiB (even); the workspace's size limit may be lower.
// WithPauseRetention must be at most the workspace's pause retention limit, which applies when it is unset or
// not positive; a larger value is rejected.
//
// If readiness fails after admission, the returned *WaitReadyFailedError carries
// the live session so callers can close it or continue waiting.
// Data-plane origins are regional and shareable; session credentials keep routes isolated.
func (c *Client) Create(ctx context.Context, opts ...CreateOption) (*Session, error) {
	session, _, err := c.create(ctx, nil, opts...)
	return session, err
}

// CreateWithInjectionCredentials uses the atomic credential admission RPC, even for an empty list.
func (c *Client) CreateWithInjectionCredentials(
	ctx context.Context, credentials []InjectionCredentialInput, opts ...CreateOption,
) (*Session, []InjectionCredentialMetadata, error) {
	return c.create(ctx, &credentials, opts...)
}

func (c *Client) create(ctx context.Context, credentials *[]InjectionCredentialInput, opts ...CreateOption) (*Session, []InjectionCredentialMetadata, error) {
	var metadata []InjectionCredentialMetadata
	cfg := defaultCreateConfig(c)
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.applyCreate(&cfg)
	}
	if cfg.githubTokenInjection {
		inputs, err := githubInjectionCredentials(cfg.githubToken)
		if err != nil {
			return nil, metadata, err
		}
		if cfg.cloneRepoURL != "" {
			return nil, metadata, errors.New("sandbox: GitHub token injection requires cloning after creation")
		}
		if err := githubInjectionEnv(cfg.env); err != nil {
			return nil, metadata, err
		}
		if credentials != nil {
			inputs = append(append([]InjectionCredentialInput{}, (*credentials)...), inputs...)
		}
		credentials = &inputs
	}
	if err := ValidateCreateResources(cfg.cpuCores, cfg.memoryMB, cfg.diskSizeGB); err != nil {
		return nil, metadata, err
	}
	containerImageRef := ""
	if cfg.containerImage != nil {
		if cfg.containerImage.ref == "" {
			return nil, metadata, errors.New("sandbox: container image ref is required")
		}
		containerImageRef = cfg.containerImage.ref
	}
	sourceCount := 0
	for _, source := range []string{cfg.image, cfg.snapshotID, cfg.templateSpecID, containerImageRef} {
		if source != "" {
			sourceCount++
		}
	}
	if sourceCount > 1 {
		return nil, metadata, errors.New("sandbox: only one of image, container image, snapshot, or template spec may be set")
	}
	if cfg.fromBaseImageSet && !wellFormedBase(cfg.fromBaseImage) {
		return nil, metadata, errors.New("sandbox: not a valid sandbox base version")
	}
	if cfg.fromBaseImageSet && sourceCount > 0 {
		return nil, metadata, errors.New("sandbox: from base image cannot be combined with image, container image, snapshot, or template spec")
	}
	req := &sandboxv1.CreateSessionRequest{
		OwnerType:         defaultCreateOwnerType,
		OwnerId:           defaultCreateOwnerID,
		Name:              cfg.name,
		AllowInbound:      &cfg.allowInbound,
		AllowOutbound:     &cfg.allowOutbound,
		Metadata:          cloneStringMap(cfg.metadata),
		Tags:              append([]string(nil), cfg.tags...),
		Env:               cloneStringMap(cfg.env),
		SshAuthorizedKeys: append([]string(nil), cfg.sshKeys...),
		EnableOpencode:    cfg.enableOpenCode,
		CloneRepoUrl:      cfg.cloneRepoURL,
		SetupEnv:          cloneStringMap(cfg.setupEnv),
		SetupSecrets:      cloneStringMap(cfg.setupSecrets),
		SecretOverrides:   cloneStringMap(cfg.secretOverrides),
		SecretPolicies:    append([]string(nil), cfg.secretPolicies...),
		SecretFiles:       cloneSecretFiles(cfg.secretFiles),
	}
	if !validateSecretFiles(cfg.secretFiles, 0) {
		return nil, metadata, errors.New("sandbox: invalid direct secret files")
	}
	for _, file := range cfg.secretFiles {
		if _, ok := file.Format.(*RuntimeSecretFileSource); ok {
			return nil, metadata, errors.New("sandbox: source paths require a template build; direct files supply content")
		}
	}
	if cfg.directRuntime != nil {
		if cfg.templateSpecID != "" {
			return nil, metadata, errors.New("sandbox: direct runtime conflicts with template spec source")
		}
		runtime, err := directRuntimeProto(*cfg.directRuntime)
		if err != nil {
			return nil, metadata, err
		}
		req.Runtime = runtime
		for target := range runtime.SecretEnv {
			if _, ok := req.Env[target]; ok {
				return nil, metadata, errors.New("sandbox: secret target conflicts with session environment")
			}
		}
		for target := range runtime.VariableEnv {
			if _, ok := req.Env[target]; ok {
				return nil, metadata, errors.New("sandbox: variable target conflicts with session environment")
			}
		}
	}
	if cfg.publicEgress != nil || len(cfg.allowDomains) > 0 || len(cfg.allowCIDRs) > 0 || cfg.interceptHTTPS || len(cfg.allowedPorts) > 0 ||
		len(cfg.httpRules) > 0 {
		httpRules, err := egressHTTPRulesToProto(cfg.httpRules)
		if err != nil {
			return nil, metadata, err
		}
		req.Egress = &sandboxv1.SessionEgressPolicy{
			AllowDomains:   append([]string(nil), cfg.allowDomains...),
			AllowCidrs:     append([]string(nil), cfg.allowCIDRs...),
			InterceptHttps: cfg.interceptHTTPS,
			AllowedPorts:   append([]uint32(nil), cfg.allowedPorts...),
			PublicEgress:   publicEgressToProto(cfg.publicEgress),
			HttpRules:      httpRules,
		}
	}
	req.EgressPolicies = append([]string(nil), cfg.egressPolicies...)
	if len(cfg.volumes) > 0 {
		req.Volumes = make([]*sandboxv1.VolumeMount, 0, len(cfg.volumes))
		for _, volume := range cfg.volumes {
			if volume == nil {
				continue
			}
			req.Volumes = append(req.Volumes, &sandboxv1.VolumeMount{
				VolumeId:  volume.VolumeID,
				MountPath: volume.MountPath,
				Readonly:  volume.ReadOnly,
			})
		}
	}
	for _, mount := range cfg.storageMounts {
		if mount != nil {
			req.StorageMounts = append(req.StorageMounts, storageMountSpecToProto(*mount))
		}
	}
	req.DisableStorageDefaults = cfg.disableStorageDefaults
	req.ExcludedDefaultMountIds = cfg.excludedDefaultMounts

	if cfg.maxDuration != nil {
		req.MaxDuration = durationpb.New(*cfg.maxDuration)
	}
	if cfg.pauseRetention != nil && *cfg.pauseRetention > 0 {
		req.PauseRetention = durationpb.New(*cfg.pauseRetention)
	}
	if cfg.waitReady && cfg.waitForRuntime {
		req.WaitReady = true
	}
	req.WaitForRuntime = cfg.waitForRuntime
	if cfg.sticky {
		req.Sticky = true
	}
	hasSource := cfg.image != "" || cfg.snapshotID != "" || cfg.templateSpecID != "" || containerImageRef != ""
	if cfg.cpuCores != nil && (!hasSource || cfg.cpuCoresSet) {
		req.CpuCores = cfg.cpuCores
	}
	if cfg.memoryMB != nil && (!hasSource || cfg.memoryMBSet) {
		req.MemoryMb = cfg.memoryMB
	}
	if cfg.diskSizeGB != nil && (!hasSource || cfg.diskSizeGBSet) {
		req.DiskSizeGb = cfg.diskSizeGB
	}
	if cfg.image != "" {
		req.RegistryRef = &cfg.image
	} else if cfg.snapshotID != "" {
		req.SnapshotId = &cfg.snapshotID
	} else if cfg.templateSpecID != "" {
		req.TemplateSpecId = &cfg.templateSpecID
	} else if cfg.containerImage != nil {
		// The SDK waits on the build itself, so the create RPC never stays open for the whole build.
		req.ContainerImage = &sandboxv1.CreateSessionContainerImage{
			Ref: cfg.containerImage.ref, CredentialId: cfg.containerImage.options.Credential, FailIfNotReady: true,
		}
	}
	if cfg.fromBaseImageSet {
		req.BaseImageVersion = &cfg.fromBaseImage
	}
	if workspaceID := strings.TrimSpace(cfg.workspaceID); workspaceID != "" {
		req.WorkspaceId = &workspaceID
	}
	if cfg.disableTailnet && cfg.tailnet != nil {
		return nil, metadata, errors.New("choose a Tailscale connection or disable Tailscale")
	}
	req.DisableTailnet = cfg.disableTailnet
	if cfg.tailnet != nil {
		tailnet, err := tailnetAttachmentProto(*cfg.tailnet)
		if err != nil {
			return nil, metadata, err
		}
		req.Tailnet = tailnet
	}

	waitTimeout := effectiveCreateWaitTimeout(cfg)
	buildCtx := ctx
	if cfg.containerImage != nil && cfg.waitTimeoutSet && waitTimeout > 0 {
		var cancel context.CancelFunc
		buildCtx, cancel = context.WithTimeout(ctx, waitTimeout)
		defer cancel()
	}
	var created *sandboxv1.CreateSessionResponse
	for attempt := 1; ; attempt++ {
		var err error
		created, metadata, err = c.sendCreateSession(ctx, req, credentials, cfg.waitReady || cfg.waitForRuntime, waitTimeout)
		if err == nil {
			break
		}
		if buildID := containerImageBuildToAwait(cfg.containerImage, attempt, err); buildID != "" {
			waitCtx, cancel := context.WithTimeout(buildCtx, containerImageBuildWaitTimeout)
			_, waitErr := c.waitForTemplateBuild(waitCtx, buildID, cfg.containerImage.options.OnBuildEvent)
			cancel()
			if waitErr != nil {
				return nil, metadata, waitErr
			}
			continue
		}
		if credentials != nil {
			err = safeInjectionError(err, c)
		}
		return nil, metadata, mapCreateSessionError(ctx, c, cfg.publicEgress, err)
	}
	if err := c.checkTailnetExposure(ctx, req, created); err != nil {
		return nil, metadata, err
	}
	if err := c.verifyTailnetDNS(ctx, cfg.tailnet, created.GetSession()); err != nil {
		return nil, metadata, err
	}
	sess := newSessionFromCreate(c, created)
	if err := verifyPublicEgress(ctx, sess, cfg.publicEgress); err != nil {
		return nil, metadata, err
	}
	c.warmDataPlaneEndpoints(created.GetDataPlaneWarmEndpoints())
	if !cfg.waitReady && !cfg.waitForRuntime {
		return sess, metadata, nil
	}
	if sess.State.IsReady() {
		return sess, metadata, nil
	}
	if sess.State.IsTerminal() {
		return nil, metadata, sess.terminalStateError()
	}
	// Normal readiness waits on the stream so it can expose and prewarm the data plane during provisioning.
	if err := sess.WaitReady(ctx, waitTimeout); err != nil {
		if sess.State.IsTerminal() {
			return nil, metadata, err
		}
		return nil, metadata, &WaitReadyFailedError{Session: sess, Err: err}
	}
	return sess, metadata, nil
}

// sendCreateSession bounds each attempt separately, so a create retried after a
// long image build gets a fresh deadline.
func (c *Client) sendCreateSession(
	ctx context.Context, req *sandboxv1.CreateSessionRequest, credentials *[]InjectionCredentialInput, held bool, waitTimeout time.Duration,
) (*sandboxv1.CreateSessionResponse, []InjectionCredentialMetadata, error) {
	if held {
		var cancel context.CancelFunc
		ctx, cancel = c.heldCreateContext(ctx, waitTimeout)
		defer cancel()
	}
	if credentials == nil {
		resp, err := c.createSessionRequest(ctx, req)
		if err != nil {
			return nil, nil, err
		}
		return resp.Msg, nil, nil
	}
	inputs := make([]*sandboxv1.SessionInjectionCredentialInput, 0, len(*credentials))
	for _, input := range *credentials {
		inputs = append(inputs, input.toProto())
	}
	resp, err := c.sandbox.CreateSessionWithInjectionCredentials(ctx, connect.NewRequest(&sandboxv1.CreateSessionWithInjectionCredentialsRequest{
		Session: req, Credentials: inputs,
	}))
	if err != nil {
		return nil, nil, err
	}
	metadata := make([]InjectionCredentialMetadata, 0, len(resp.Msg.GetCredentials()))
	for _, item := range resp.Msg.GetCredentials() {
		metadata = append(metadata, injectionMetadata(item))
	}
	return resp.Msg.GetCreated(), metadata, nil
}

// A prepared image can expire between the build finishing and the retried create.
const containerImageCreateAttempts = 3
const containerImageBuildWaitTimeout = time.Hour

// containerImageBuildToAwait returns the image build a waiting create follows before retrying, or "".
func containerImageBuildToAwait(image *createContainerImage, attempt int, err error) string {
	if image == nil || image.options.FailIfNotReady || attempt >= containerImageCreateAttempts {
		return ""
	}
	return imageNotReadyBuildID(err)
}

func (c *Client) checkTailnetExposure(ctx context.Context, req *sandboxv1.CreateSessionRequest, resp *sandboxv1.CreateSessionResponse) error {
	if tailnetExposureAccepted(req.GetTailnet(), resp.GetSession().GetTailnetStatus()) {
		return nil
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_, err := c.sandbox.TerminateSession(cleanupCtx, connect.NewRequest(&sandboxv1.TerminateSessionRequest{SessionId: resp.GetSession().GetId()}))
	if err != nil {
		return fmt.Errorf("sandbox %s: server did not acknowledge tailnet exposed ports; cleanup failed: %w", resp.GetSession().GetId(), err)
	}
	return errors.New("sandbox: server does not support requested tailnet exposed ports; session terminated")
}

func effectiveCreateWaitTimeout(cfg createConfig) time.Duration {
	if cfg.templateSpecID != "" && !cfg.waitTimeoutSet {
		return DefaultTemplateSpecCreateTimeout
	}
	return cfg.waitTimeout
}

func mapCreateSessionError(ctx context.Context, client *Client, public *PublicEgress, err error) error {
	var runtimeFailure *TemplateRuntimeFailedError
	if errors.As(err, &runtimeFailure) {
		if verifyErr := verifyPublicEgress(ctx, runtimeFailure.Session, public); verifyErr != nil {
			return fmt.Errorf("%w: %w", verifyErr, err)
		}
		return err
	}
	var connectErr *connect.Error
	if errors.As(err, &connectErr) {
		for _, rawDetail := range connectErr.Details() {
			detail, detailErr := rawDetail.Value()
			if detailErr != nil {
				continue
			}
			failure, ok := detail.(*sandboxv1.TemplateRuntimeFailure)
			if !ok {
				continue
			}
			session := newSession(client, failure.GetSession())
			if verifyErr := verifyPublicEgress(ctx, session, public); verifyErr != nil {
				return verifyErr
			}
			return &TemplateRuntimeFailedError{
				Session: session,
				Reason:  failure.GetReason(),
				Err:     err,
			}
		}
	}
	switch err.(type) {
	case interface{ Unwrap() []error }, *GitOperationFailedError, *FileTooLargeError, *CapabilityUnavailableError,
		*ContainerImageNotReadyError, *ContainerImageError:
		return err
	default:
		return mapError(err)
	}
}

// List lists sessions owned by the Workspace API key.
func (c *Client) List(ctx context.Context, opts ...ListOption) ([]*Session, error) {
	cfg := defaultListConfig()
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.applyList(&cfg)
	}
	var sessions []*Session
	var pageToken string
	for {
		resp, err := c.sandbox.ListWorkspaceSandboxes(ctx, connect.NewRequest(&sandboxv1.ListWorkspaceSandboxesRequest{
			WorkspaceId:       cfg.workspaceID,
			PageSize:          automaticPageSize,
			PageToken:         pageToken,
			Tags:              append([]string(nil), cfg.tags...),
			Sticky:            cfg.sticky,
			IncludeTerminated: cfg.includeTerminated,
		}))
		if err != nil {
			return nil, mapError(err)
		}
		sessions = append(sessions, sessionsFromProto(c, resp.Msg.Sessions)...)
		pageToken, err = advancePageToken(pageToken, resp.Msg.NextPageToken)
		if err != nil {
			return nil, err
		}
		if pageToken == "" {
			return sessions, nil
		}
	}
}

func sessionsFromProto(client *Client, protoSessions []*sandboxv1.SandboxSession) []*Session {
	sessions := make([]*Session, 0, len(protoSessions))
	for _, protoSession := range protoSessions {
		sessions = append(sessions, newSession(client, protoSession))
	}
	return sessions
}

// Session returns a local session handle for an already-known session ID without an API lookup.
func (c *Client) Session(sessionID string) (*Session, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, errors.New("sandbox: session id is required")
	}
	return newSession(c, &sandboxv1.SandboxSession{Id: sessionID}), nil
}

// Get fetches a single session by ID.
func (c *Client) Get(ctx context.Context, sessionID string) (*Session, error) {
	resp, err := c.sandbox.GetSession(ctx, connect.NewRequest(&sandboxv1.GetSessionRequest{
		SessionId: sessionID,
	}))
	if err != nil {
		return nil, mapError(err)
	}

	return newSession(c, resp.Msg.Session), nil
}

// CreateAndWait is equivalent to Create with WithWaitTimeout(timeout).
//
// Deprecated: use Create, which already waits for the session to be ready.
func (c *Client) CreateAndWait(ctx context.Context, timeout time.Duration, opts ...CreateOption) (*Session, error) {
	return c.Create(ctx, append(opts, WithWaitReady(true), WithWaitTimeout(timeout))...)
}

// heldCreateContext bounds the held create under the transport timeout: the server returns 2s ahead
// of the request deadline, so the response beats the HTTP client cancel; WaitReady covers leftover budget.
func (c *Client) heldCreateContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	bound := timeout
	if c.httpClient != nil && c.httpClient.Timeout > 3*time.Second {
		if transportBound := c.httpClient.Timeout - time.Second; bound <= 0 || transportBound < bound {
			bound = transportBound
		}
	}
	if bound <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, bound)
}

// WaitSnapshotReady polls until a snapshot reaches READY or a terminal state.
func (c *Client) WaitSnapshotReady(ctx context.Context, snapshotID string, timeout time.Duration) (*Snapshot, error) {
	started := time.Now()
	deadline := started.Add(timeout)
	for time.Now().Before(deadline) {
		snap, err := c.GetSnapshot(ctx, snapshotID)
		switch {
		case retryableSnapshotNotFound(err, started):
		case err != nil:
			return nil, err
		case snap.State.IsReady():
			return snap, nil
		case snap.State == SnapshotStateFailed:
			if snap.FailureReason != "" {
				return nil, fmt.Errorf("%w: %s", ErrSnapshotFailed, snap.FailureReason)
			}
			return nil, ErrSnapshotFailed
		case snap.State.IsTerminal():
			return nil, fmt.Errorf("snapshot entered terminal state: %s", snap.State)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(snapshotReadyPollDelay(time.Since(started))):
		}
	}
	return nil, fmt.Errorf("%w: snapshot %s is still being created, call WaitSnapshotReady with this ID to keep waiting", ErrSnapshotWaitTimeout, snapshotID)
}

// CreateSnapshotAndWait creates a snapshot and waits for it to reach READY state.
// It submits asynchronously so a slow capture cannot outlive a gateway timeout.
func (c *Client) CreateSnapshotAndWait(ctx context.Context, sessionID, name string, expiresAt *time.Time, timeout time.Duration) (*Snapshot, error) {
	snap, err := c.CreateSnapshotAsync(ctx, sessionID, name, expiresAt)
	if err != nil {
		return nil, err
	}
	return c.WaitSnapshotReady(ctx, snap.ID, timeout)
}

// WaitVolumeReady polls until a volume reaches AVAILABLE or a terminal state.
func (c *Client) WaitVolumeReady(ctx context.Context, volumeID string, timeout time.Duration) (*Volume, error) {
	deadline := time.Now().Add(timeout)
	attempt := 0
	for time.Now().Before(deadline) {
		vol, err := c.GetVolume(ctx, volumeID)
		if err != nil {
			return nil, err
		}
		if vol.State.IsReady() {
			return vol, nil
		}
		if vol.State.IsTerminal() {
			return nil, fmt.Errorf("volume entered terminal state: %s", vol.State)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(pollBackoff(attempt)):
		}
		attempt++
	}
	return nil, fmt.Errorf("timeout waiting for volume %s to become ready", volumeID)
}

type authInterceptor struct {
	authToken secret
}

func (i *authInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		if req.Spec().IsClient {
			i.setHeaders(req.Header())
		}
		return next(ctx, req)
	}
}

func (i *authInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

func (i *authInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		i.setHeaders(conn.RequestHeader())
		return conn
	}
}

func (i *authInterceptor) setHeaders(header http.Header) {
	setClientAuthHeaders(header, i.authToken.reveal())
}

func setClientAuthHeaders(header http.Header, authToken string) {
	header.Set(headerAuthorization, "Bearer "+authToken)
	sdkmeta.SetRequestIdentity(header)
	clientinfo.SetHeaders(header)
}

func (c *Client) setAuthHeaders(headers http.Header) {
	if c == nil {
		return
	}
	setClientAuthHeaders(headers, c.authToken.reveal())
}

func (c *Client) gatewaySSHURL(sessionID string) string {
	if c == nil || strings.TrimSpace(c.gatewayAddress) == "" || strings.TrimSpace(sessionID) == "" {
		return ""
	}

	u, err := url.Parse(c.gatewayAddress)
	if err != nil {
		return ""
	}

	u.Path = path.Join(strings.TrimRight(u.Path, "/"), "v1", "ssh", sessionID)
	u.RawQuery = ""
	u.Fragment = ""
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	}
	return u.String()
}

func deriveGatewayAddress(baseURL string) string {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || u.Host == "" {
		return ""
	}

	u.User = nil
	host := strings.ToLower(u.Hostname())
	port := u.Port()

	switch {
	case strings.HasPrefix(host, "api."):
		host = "sandbox-gateway." + strings.TrimPrefix(host, "api.")
	case strings.HasPrefix(host, "app."):
		host = "sandbox-gateway." + strings.TrimPrefix(host, "app.")
	default:
		host = "sandbox-gateway." + host
	}

	u.Host = host
	if port != "" {
		u.Host = net.JoinHostPort(host, port)
	}
	u.Path = ""
	u.RawPath = ""
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

// CIRunnerSize is a Linux x64 runner size a Luxor CI job can run on.
type CIRunnerSize struct {
	// USDPerMinute is the workspace list price in decimal USD, or empty if unavailable.
	USDPerMinute string
	RunsOnLabel  string
	CPU          int32
	MemoryGiB    int32
}

// CIRunnerSizes are the sizes Luxor CI can run for a workspace, within its job-size limits, smallest first.
type CIRunnerSizes struct {
	Sizes []CIRunnerSize
	// DefaultRunsOnLabel is the size for a job whose runs-on names none.
	DefaultRunsOnLabel string
}

// ListCIRunnerSizes returns the Luxor CI runner sizes for the API key's workspace.
func (c *Client) ListCIRunnerSizes(ctx context.Context) (*CIRunnerSizes, error) {
	resp, err := c.sandbox.ListCIRunnerSizes(ctx, connect.NewRequest(&sandboxv1.ListCIRunnerSizesRequest{}))
	if err != nil {
		return nil, mapError(err)
	}
	sizes := &CIRunnerSizes{DefaultRunsOnLabel: resp.Msg.GetDefaultRunsOnLabel()}
	for _, size := range resp.Msg.GetSizes() {
		sizes.Sizes = append(sizes.Sizes, CIRunnerSize{
			RunsOnLabel:  size.GetRunsOnLabel(),
			USDPerMinute: size.GetUsdPerMinute(),
			CPU:          size.GetCpu(),
			MemoryGiB:    size.GetMemory(),
		})
	}
	return sizes, nil
}

// GetUsage returns current usage against limits for the API key's workspace.
//
// Concurrent compute is reported as "max_concurrent_vcpus" (a count) and "max_concurrent_memory" (bytes) when the
// workspace has those limits. "max_concurrent_jobs" is still returned for older clients; prefer the compute entries.
func (c *Client) GetUsage(ctx context.Context) ([]WorkspaceUsageLimit, error) {
	resp, err := c.sandbox.GetWorkspaceSandboxUsage(ctx, connect.NewRequest(&sandboxv1.GetWorkspaceSandboxUsageRequest{}))
	if err != nil {
		return nil, mapError(err)
	}
	limits := make([]WorkspaceUsageLimit, 0, len(resp.Msg.GetLimits()))
	for _, limit := range resp.Msg.GetLimits() {
		limits = append(limits, workspaceUsageLimitFromProto(limit))
	}
	return limits, nil
}

// BaseImageDefaults is what a sandbox in a workspace gets when its request names no base.
type BaseImageDefaults struct {
	WorkspaceID string `json:"workspace_id"`
	// BaseImageVersion is "v1" or "v2".
	BaseImageVersion string `json:"base_image_version"`
	BaseImageID      string `json:"base_image_id"`
	// User and Workdir are the guest account and its home directory.
	User    string `json:"user"`
	Workdir string `json:"workdir"`
	// AvailableBaseImageVersions lists the versions a request may name, for pickers; the server still decides.
	AvailableBaseImageVersions []string `json:"available_base_image_versions"`
	// Template is what a template that names no specVersion and no base gets; it can differ from the sandbox base.
	Template TemplateBaseImageDefaults `json:"template"`
	Warnings []SandboxWarning          `json:"warnings,omitempty"`
}

// TemplateBaseImageDefaults is what a template that names no specVersion and no base gets.
type TemplateBaseImageDefaults struct {
	BaseImageVersion string `json:"base_image_version"`
	BaseImageID      string `json:"base_image_id"`
	SpecVersion      string `json:"spec_version"`
	User             string `json:"user"`
	Workdir          string `json:"workdir"`
	// GitWorkdir is the default checkout directory of a template with a Git context.
	GitWorkdir string `json:"git_workdir"`
}

// GetBaseImageDefaults returns the workspace's default base. An empty workspaceID uses the API key's workspace.
func (c *Client) GetBaseImageDefaults(ctx context.Context, workspaceID string) (*BaseImageDefaults, error) {
	resp, err := c.sandbox.GetBaseImageDefaults(ctx, connect.NewRequest(&sandboxv1.GetBaseImageDefaultsRequest{
		WorkspaceId: strings.TrimSpace(workspaceID),
	}))
	if err != nil {
		return nil, mapError(err)
	}
	defaults, template := resp.Msg.GetDefaults(), resp.Msg.GetDefaults().GetTemplate()
	return &BaseImageDefaults{
		WorkspaceID:                defaults.GetWorkspaceId(),
		BaseImageVersion:           defaults.GetBaseImageVersion(),
		BaseImageID:                defaults.GetBaseImageId(),
		User:                       defaults.GetUser(),
		Workdir:                    defaults.GetWorkdir(),
		AvailableBaseImageVersions: append([]string{}, defaults.GetAvailableBaseImageVersions()...),
		Template: TemplateBaseImageDefaults{
			BaseImageVersion: template.GetBaseImageVersion(),
			BaseImageID:      template.GetBaseImageId(),
			SpecVersion:      template.GetSpecVersion(),
			User:             template.GetUser(),
			Workdir:          template.GetWorkdir(),
			GitWorkdir:       template.GetGitWorkdir(),
		},
		Warnings: sandboxWarningsFromProto(resp.Msg.GetWarnings()),
	}, nil
}

func verifyPublicEgress(ctx context.Context, session *Session, requested *PublicEgress) error {
	if publicEgressAcknowledged(requested, session.Egress().PublicEgress) {
		return nil
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	return errors.Join(errors.New("server does not support public egress restrictions"), session.Close(cleanupCtx))
}

// The compatibility route rejects unsupported API pods before allocation.
func (c *Client) createSessionRequest(ctx context.Context, request *sandboxv1.CreateSessionRequest) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
	if request.GetEgress().GetPublicEgress() != nil {
		response, err := c.sandbox.CreateSessionWithPublicEgress(ctx, connect.NewRequest(&sandboxv1.CreateSessionWithPublicEgressRequest{Request: request}))
		if err != nil {
			return nil, err
		}
		return unwrapPublicEgressResponse(response, response.Msg.GetResponse()), nil
	}
	return c.sandbox.CreateSession(ctx, connect.NewRequest(request))
}

// Unwrap compatibility responses while preserving transport metadata.
func unwrapPublicEgressResponse[Outer, Inner any](outer *connect.Response[Outer], message *Inner) *connect.Response[Inner] {
	inner := connect.NewResponse(message)
	for key, values := range outer.Header() {
		inner.Header()[key] = append([]string(nil), values...)
	}
	for key, values := range outer.Trailer() {
		inner.Trailer()[key] = append([]string(nil), values...)
	}
	return inner
}

// GetSessionCost returns what a session has cost so far, at list price before credits.
func (c *Client) GetSessionCost(ctx context.Context, sessionID string) (*SessionCost, error) {
	resp, err := c.sandbox.GetSessionCost(ctx, connect.NewRequest(&sandboxv1.GetSessionCostRequest{SessionId: strings.TrimSpace(sessionID)}))
	if err != nil {
		return nil, mapError(err)
	}
	return sessionCostFromProto(resp.Msg.GetCost()), nil
}

// BatchGetSessionCosts returns the cost of 1 to 100 sessions in one workspace.
// An empty workspaceID uses the caller's workspace.
func (c *Client) BatchGetSessionCosts(ctx context.Context, sessionIDs []string, workspaceID string) (*SessionCostBatch, error) {
	trimmedIDs := make([]string, len(sessionIDs))
	for i, sessionID := range sessionIDs {
		trimmedIDs[i] = strings.TrimSpace(sessionID)
	}
	resp, err := c.sandbox.BatchGetSessionCosts(ctx, connect.NewRequest(&sandboxv1.BatchGetSessionCostsRequest{
		WorkspaceId: strings.TrimSpace(workspaceID),
		SessionIds:  trimmedIDs,
	}))
	if err != nil {
		return nil, mapError(err)
	}
	batch := &SessionCostBatch{
		Costs:             make([]*SessionCost, 0, len(resp.Msg.GetCosts())),
		MissingSessionIDs: resp.Msg.GetMissingSessionIds(),
	}
	for _, cost := range resp.Msg.GetCosts() {
		batch.Costs = append(batch.Costs, sessionCostFromProto(cost))
	}
	return batch, nil
}
