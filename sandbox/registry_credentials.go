package sandbox

import (
	"context"
	"errors"
	"strings"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

type RegistryCredentialKind string

const (
	RegistryCredentialKindUnspecified RegistryCredentialKind = "UNSPECIFIED"
	// RegistryCredentialKindBasic is a username and password or access token: Docker Hub, GHCR, Azure ACR or a
	// self-hosted registry.
	RegistryCredentialKindBasic RegistryCredentialKind = "BASIC"
	// RegistryCredentialKindGCPServiceAccount is a Google Cloud service account key for Artifact Registry.
	RegistryCredentialKindGCPServiceAccount RegistryCredentialKind = "GCP_SERVICE_ACCOUNT"
	// RegistryCredentialKindAWSAccessKey is an AWS access key pair for ECR.
	RegistryCredentialKindAWSAccessKey RegistryCredentialKind = "AWS_ACCESS_KEY"
	// RegistryCredentialKindAWSRole is an IAM role Luxor assumes with the workspace ID as external ID; nothing
	// secret is stored.
	RegistryCredentialKindAWSRole RegistryCredentialKind = "AWS_ROLE"
)

// RegistryCredentialAuth is the secret part of a registry credential, sent on create and update only. Build one with
// RegistryBasicAuth, RegistryGCPServiceAccountAuth, RegistryAWSAccessKeyAuth or RegistryAWSRoleAuth; printing it
// never shows the secret.
type RegistryCredentialAuth struct {
	kind     RegistryCredentialKind
	username string
	secret   secret
	roleARN  string
}

func RegistryBasicAuth(username, password string) RegistryCredentialAuth {
	return RegistryCredentialAuth{kind: RegistryCredentialKindBasic, username: username, secret: newSecret(password)}
}

func RegistryGCPServiceAccountAuth(jsonKey string) RegistryCredentialAuth {
	return RegistryCredentialAuth{kind: RegistryCredentialKindGCPServiceAccount, secret: newSecret(jsonKey)}
}

func RegistryAWSAccessKeyAuth(accessKeyID, secretAccessKey string) RegistryCredentialAuth {
	return RegistryCredentialAuth{kind: RegistryCredentialKindAWSAccessKey, username: accessKeyID, secret: newSecret(secretAccessKey)}
}

func RegistryAWSRoleAuth(roleARN string) RegistryCredentialAuth {
	return RegistryCredentialAuth{kind: RegistryCredentialKindAWSRole, roleARN: roleARN}
}

func (a RegistryCredentialAuth) Kind() RegistryCredentialKind { return a.kind }

func (a RegistryCredentialAuth) String() string { return "RegistryCredentialAuth{" + string(a.kind) + "}" }

func (a RegistryCredentialAuth) GoString() string { return a.String() }

var errRegistryCredentialAuth = errors.New("sandbox: registry credential auth is required; use RegistryBasicAuth, " +
	"RegistryGCPServiceAccountAuth, RegistryAWSAccessKeyAuth or RegistryAWSRoleAuth")

func (a RegistryCredentialAuth) toProto() (*sandboxv1.RegistryCredentialAuth, error) {
	switch a.kind {
	case RegistryCredentialKindBasic:
		return &sandboxv1.RegistryCredentialAuth{Auth: &sandboxv1.RegistryCredentialAuth_Basic{Basic: &sandboxv1.RegistryBasicAuth{
			Username: strings.TrimSpace(a.username), Password: a.secret.reveal(),
		}}}, nil
	case RegistryCredentialKindGCPServiceAccount:
		return &sandboxv1.RegistryCredentialAuth{Auth: &sandboxv1.RegistryCredentialAuth_GcpServiceAccount{
			GcpServiceAccount: &sandboxv1.RegistryGCPServiceAccount{JsonKey: a.secret.reveal()},
		}}, nil
	case RegistryCredentialKindAWSAccessKey:
		return &sandboxv1.RegistryCredentialAuth{Auth: &sandboxv1.RegistryCredentialAuth_AwsAccessKey{
			AwsAccessKey: &sandboxv1.RegistryAWSAccessKey{AccessKeyId: strings.TrimSpace(a.username), SecretAccessKey: a.secret.reveal()},
		}}, nil
	case RegistryCredentialKindAWSRole:
		return &sandboxv1.RegistryCredentialAuth{Auth: &sandboxv1.RegistryCredentialAuth_AwsRole{
			AwsRole: &sandboxv1.RegistryAWSRole{RoleArn: strings.TrimSpace(a.roleARN)},
		}}, nil
	}
	return nil, errRegistryCredentialAuth
}

// RegistryCredential is a registry credential's metadata; its secret is never returned.
type RegistryCredential struct {
	ID          string
	WorkspaceID string
	// RegistryHost is the normalized registry host, e.g. ghcr.io or index.docker.io.
	RegistryHost string
	Kind         RegistryCredentialKind
	// Username is the basic username, the AWS access key ID or the service account email.
	Username   string
	AWSRoleARN string
	CreatedAt  time.Time
	UpdatedAt  time.Time
	// LastUsedAt is when a template build last used the credential; zero when never.
	LastUsedAt time.Time
	Revision   int64
}

type RegistryCredentialList struct {
	Credentials []*RegistryCredential
	// AWSPrincipalARN is the principal an AWS role credential's trust policy must allow; empty when AWS roles are
	// unavailable.
	AWSPrincipalARN string
}

type RegistryCredentialTestReason string

const (
	RegistryCredentialTestReasonUnspecified         RegistryCredentialTestReason = "UNSPECIFIED"
	RegistryCredentialTestReasonOK                  RegistryCredentialTestReason = "OK"
	RegistryCredentialTestReasonAuthFailed          RegistryCredentialTestReason = "AUTH_FAILED"
	RegistryCredentialTestReasonImageNotFound       RegistryCredentialTestReason = "IMAGE_NOT_FOUND"
	RegistryCredentialTestReasonSecretMissing       RegistryCredentialTestReason = "SECRET_MISSING"
	RegistryCredentialTestReasonRegistryUnavailable RegistryCredentialTestReason = "REGISTRY_UNAVAILABLE"
	RegistryCredentialTestReasonRoleUnavailable     RegistryCredentialTestReason = "ROLE_UNAVAILABLE"
	RegistryCredentialTestReasonImageUnsupported    RegistryCredentialTestReason = "IMAGE_UNSUPPORTED"
)

type RegistryCredentialTest struct {
	OK     bool
	Reason RegistryCredentialTestReason
	// Message says why the test failed; empty when OK.
	Message string
	// ImageDigest is the image's linux/amd64 manifest digest when OK.
	ImageDigest string
}

// RegistryCredentialClient manages the workspace registry credentials container image builds pull private images
// with. Only workspace admins and API keys with Secrets access may change or test them.
type RegistryCredentialClient struct {
	client *Client
}

// CreateRegistryCredentialOptions sets WorkspaceID for service tokens; a workspace API key's workspace is the default.
type CreateRegistryCredentialOptions struct {
	WorkspaceID string
}

// Create saves a credential for a registry host such as ghcr.io or docker.io.
func (r *RegistryCredentialClient) Create(
	ctx context.Context, registryHost string, auth RegistryCredentialAuth, opts ...CreateRegistryCredentialOptions,
) (*RegistryCredential, error) {
	authProto, err := auth.toProto()
	if err != nil {
		return nil, err
	}
	resp, err := r.client.sandbox.CreateRegistryCredential(ctx, connect.NewRequest(&sandboxv1.CreateRegistryCredentialRequest{
		WorkspaceId:  strings.TrimSpace(firstOption(opts).WorkspaceID),
		RegistryHost: strings.TrimSpace(registryHost),
		Auth:         authProto,
	}))
	if err != nil {
		return nil, mapError(err)
	}
	return registryCredentialFromProto(resp.Msg.GetCredential()), nil
}

func (r *RegistryCredentialClient) Get(ctx context.Context, credentialID string) (*RegistryCredential, error) {
	resp, err := r.client.sandbox.GetRegistryCredential(ctx, connect.NewRequest(&sandboxv1.GetRegistryCredentialRequest{
		CredentialId: strings.TrimSpace(credentialID),
	}))
	if err != nil {
		return nil, mapError(err)
	}
	return registryCredentialFromProto(resp.Msg.GetCredential()), nil
}

// List returns the workspace's credentials; an empty workspaceID uses the API key's workspace.
func (r *RegistryCredentialClient) List(ctx context.Context, workspaceID string) (*RegistryCredentialList, error) {
	resp, err := r.client.sandbox.ListRegistryCredentials(ctx, connect.NewRequest(&sandboxv1.ListRegistryCredentialsRequest{
		WorkspaceId: strings.TrimSpace(workspaceID),
	}))
	if err != nil {
		return nil, mapError(err)
	}
	list := &RegistryCredentialList{AWSPrincipalARN: resp.Msg.GetAwsPrincipalArn()}
	for _, credential := range resp.Msg.GetCredentials() {
		list.Credentials = append(list.Credentials, registryCredentialFromProto(credential))
	}
	return list, nil
}

// RegistryCredentialRevision guards Update and Delete; zero reads the current revision first.
type RegistryCredentialRevision struct {
	ExpectedRevision int64
}

// Update replaces the credential's secret (rotates it); the registry host stays.
func (r *RegistryCredentialClient) Update(
	ctx context.Context, credentialID string, auth RegistryCredentialAuth, opts ...RegistryCredentialRevision,
) (*RegistryCredential, error) {
	authProto, err := auth.toProto()
	if err != nil {
		return nil, err
	}
	revision, err := r.revision(ctx, credentialID, opts)
	if err != nil {
		return nil, err
	}
	resp, err := r.client.sandbox.UpdateRegistryCredential(ctx, connect.NewRequest(&sandboxv1.UpdateRegistryCredentialRequest{
		CredentialId: strings.TrimSpace(credentialID), Auth: authProto, ExpectedRevision: revision,
	}))
	if err != nil {
		return nil, mapError(err)
	}
	return registryCredentialFromProto(resp.Msg.GetCredential()), nil
}

// Delete removes the credential and its secret.
func (r *RegistryCredentialClient) Delete(ctx context.Context, credentialID string, opts ...RegistryCredentialRevision) error {
	revision, err := r.revision(ctx, credentialID, opts)
	if err != nil {
		return err
	}
	_, err = r.client.sandbox.DeleteRegistryCredential(ctx, connect.NewRequest(&sandboxv1.DeleteRegistryCredentialRequest{
		CredentialId: strings.TrimSpace(credentialID), ExpectedRevision: revision,
	}))
	return mapError(err)
}

// Test reads image's manifest with the credential, as a build would; a rejected credential is a result, not an error.
func (r *RegistryCredentialClient) Test(ctx context.Context, credentialID, image string) (*RegistryCredentialTest, error) {
	resp, err := r.client.sandbox.TestRegistryCredential(ctx, connect.NewRequest(&sandboxv1.TestRegistryCredentialRequest{
		CredentialId: strings.TrimSpace(credentialID), Image: strings.TrimSpace(image),
	}))
	if err != nil {
		return nil, mapError(err)
	}
	return &RegistryCredentialTest{
		OK: resp.Msg.GetOk(),
		Reason: RegistryCredentialTestReason(strings.TrimPrefix(resp.Msg.GetReason().String(),
			"REGISTRY_CREDENTIAL_TEST_REASON_")),
		Message:     resp.Msg.GetMessage(),
		ImageDigest: resp.Msg.GetImageDigest(),
	}, nil
}

func (r *RegistryCredentialClient) revision(ctx context.Context, credentialID string, opts []RegistryCredentialRevision) (int64, error) {
	if revision := firstOption(opts).ExpectedRevision; revision > 0 {
		return revision, nil
	}
	current, err := r.Get(ctx, credentialID)
	if err != nil {
		return 0, err
	}
	return current.Revision, nil
}

func registryCredentialFromProto(p *sandboxv1.RegistryCredential) *RegistryCredential {
	if p == nil {
		return nil
	}
	out := &RegistryCredential{
		ID: p.GetId(), WorkspaceID: p.GetWorkspaceId(), RegistryHost: p.GetRegistryHost(),
		Kind:     RegistryCredentialKind(strings.TrimPrefix(p.GetKind().String(), "REGISTRY_CREDENTIAL_KIND_")),
		Username: p.GetUsername(), AWSRoleARN: p.GetAwsRoleArn(), Revision: p.GetRevision(),
	}
	if p.GetCreatedAt() != nil {
		out.CreatedAt = p.GetCreatedAt().AsTime()
	}
	if p.GetUpdatedAt() != nil {
		out.UpdatedAt = p.GetUpdatedAt().AsTime()
	}
	if p.GetLastUsedAt() != nil {
		out.LastUsedAt = p.GetLastUsedAt().AsTime()
	}
	return out
}
