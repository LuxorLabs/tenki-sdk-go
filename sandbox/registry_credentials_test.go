package sandbox

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
	"google.golang.org/protobuf/proto"
)

const registryCredentialID = "0195f137-9a14-7a0b-b829-4e6ff55e2fc5"

type registryCredentialHandler struct {
	sandboxv1connect.UnimplementedSandboxServiceHandler
	mu       sync.Mutex
	requests []proto.Message
}

func (h *registryCredentialHandler) record(msg proto.Message) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.requests = append(h.requests, msg)
}

func registryCredentialMessage(revision int64) *sandboxv1.RegistryCredential {
	return &sandboxv1.RegistryCredential{
		Id: registryCredentialID, WorkspaceId: "ws-1", RegistryHost: "ghcr.io",
		Kind: sandboxv1.RegistryCredentialKind_REGISTRY_CREDENTIAL_KIND_BASIC, Username: "robot", Revision: revision,
	}
}

func (h *registryCredentialHandler) CreateRegistryCredential(
	_ context.Context, req *connect.Request[sandboxv1.CreateRegistryCredentialRequest],
) (*connect.Response[sandboxv1.CreateRegistryCredentialResponse], error) {
	h.record(req.Msg)
	return connect.NewResponse(&sandboxv1.CreateRegistryCredentialResponse{Credential: registryCredentialMessage(1)}), nil
}

func (h *registryCredentialHandler) GetRegistryCredential(
	_ context.Context, req *connect.Request[sandboxv1.GetRegistryCredentialRequest],
) (*connect.Response[sandboxv1.GetRegistryCredentialResponse], error) {
	h.record(req.Msg)
	return connect.NewResponse(&sandboxv1.GetRegistryCredentialResponse{Credential: registryCredentialMessage(3)}), nil
}

func (h *registryCredentialHandler) ListRegistryCredentials(
	_ context.Context, req *connect.Request[sandboxv1.ListRegistryCredentialsRequest],
) (*connect.Response[sandboxv1.ListRegistryCredentialsResponse], error) {
	h.record(req.Msg)
	return connect.NewResponse(&sandboxv1.ListRegistryCredentialsResponse{
		Credentials: []*sandboxv1.RegistryCredential{registryCredentialMessage(3)}, AwsPrincipalArn: "arn:aws:iam::000000000000:role/luxor",
	}), nil
}

func (h *registryCredentialHandler) UpdateRegistryCredential(
	_ context.Context, req *connect.Request[sandboxv1.UpdateRegistryCredentialRequest],
) (*connect.Response[sandboxv1.UpdateRegistryCredentialResponse], error) {
	h.record(req.Msg)
	return connect.NewResponse(&sandboxv1.UpdateRegistryCredentialResponse{Credential: registryCredentialMessage(req.Msg.GetExpectedRevision() + 1)}), nil
}

func (h *registryCredentialHandler) DeleteRegistryCredential(
	_ context.Context, req *connect.Request[sandboxv1.DeleteRegistryCredentialRequest],
) (*connect.Response[sandboxv1.DeleteRegistryCredentialResponse], error) {
	h.record(req.Msg)
	return connect.NewResponse(&sandboxv1.DeleteRegistryCredentialResponse{}), nil
}

func (h *registryCredentialHandler) TestRegistryCredential(
	_ context.Context, req *connect.Request[sandboxv1.TestRegistryCredentialRequest],
) (*connect.Response[sandboxv1.TestRegistryCredentialResponse], error) {
	h.record(req.Msg)
	return connect.NewResponse(&sandboxv1.TestRegistryCredentialResponse{
		Reason: sandboxv1.RegistryCredentialTestReason_REGISTRY_CREDENTIAL_TEST_REASON_AUTH_FAILED, Message: "IMAGE_REGISTRY_AUTH_FAILED: rejected",
	}), nil
}

func newRegistryCredentialHarness(t *testing.T, handler *registryCredentialHandler) *Client {
	t.Helper()
	mux := http.NewServeMux()
	path, h := sandboxv1connect.NewSandboxServiceHandler(handler)
	mux.Handle(path, h)
	server := httptest.NewUnstartedServer(mux)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	client, err := New(WithAuthToken("tk_test"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestRegistryCredentialClientWireContract(t *testing.T) {
	t.Parallel()

	handler := &registryCredentialHandler{}
	credentials := newRegistryCredentialHarness(t, handler).RegistryCredentials()
	ctx := context.Background()

	created, err := credentials.Create(ctx, " ghcr.io ", RegistryBasicAuth("robot", "hunter2"))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.Kind != RegistryCredentialKindBasic || created.RegistryHost != "ghcr.io" || created.Revision != 1 {
		t.Fatalf("created = %+v", created)
	}
	for _, auth := range []RegistryCredentialAuth{
		RegistryGCPServiceAccountAuth("{}"),
		RegistryAWSAccessKeyAuth("AKIAEXAMPLEEXAMPLE", "aws-secret"),
		RegistryAWSRoleAuth("arn:aws:iam::111111111111:role/pull"),
	} {
		if _, err := credentials.Create(ctx, "registry.example.com", auth, CreateRegistryCredentialOptions{WorkspaceID: "ws-1"}); err != nil {
			t.Fatalf("create %s: %v", auth.Kind(), err)
		}
	}
	list, err := credentials.List(ctx, "")
	if err != nil || len(list.Credentials) != 1 || list.AWSPrincipalARN == "" {
		t.Fatalf("list = %+v, %v", list, err)
	}
	rotated, err := credentials.Update(ctx, registryCredentialID, RegistryBasicAuth("robot", "rotated"))
	if err != nil || rotated.Revision != 4 {
		t.Fatalf("update = %+v, %v; want the current revision 3 to be read and sent", rotated, err)
	}
	if err := credentials.Delete(ctx, registryCredentialID, RegistryCredentialRevision{ExpectedRevision: 4}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	result, err := credentials.Test(ctx, registryCredentialID, " ghcr.io/acme/app ")
	if err != nil || result.OK || result.Reason != RegistryCredentialTestReasonAuthFailed || result.Message == "" {
		t.Fatalf("test = %+v, %v", result, err)
	}

	want := []proto.Message{
		&sandboxv1.CreateRegistryCredentialRequest{RegistryHost: "ghcr.io", Auth: &sandboxv1.RegistryCredentialAuth{
			Auth: &sandboxv1.RegistryCredentialAuth_Basic{Basic: &sandboxv1.RegistryBasicAuth{Username: "robot", Password: "hunter2"}},
		}},
		&sandboxv1.CreateRegistryCredentialRequest{WorkspaceId: "ws-1", RegistryHost: "registry.example.com", Auth: &sandboxv1.RegistryCredentialAuth{
			Auth: &sandboxv1.RegistryCredentialAuth_GcpServiceAccount{GcpServiceAccount: &sandboxv1.RegistryGCPServiceAccount{JsonKey: "{}"}},
		}},
		&sandboxv1.CreateRegistryCredentialRequest{WorkspaceId: "ws-1", RegistryHost: "registry.example.com", Auth: &sandboxv1.RegistryCredentialAuth{
			Auth: &sandboxv1.RegistryCredentialAuth_AwsAccessKey{AwsAccessKey: &sandboxv1.RegistryAWSAccessKey{
				AccessKeyId: "AKIAEXAMPLEEXAMPLE", SecretAccessKey: "aws-secret",
			}},
		}},
		&sandboxv1.CreateRegistryCredentialRequest{WorkspaceId: "ws-1", RegistryHost: "registry.example.com", Auth: &sandboxv1.RegistryCredentialAuth{
			Auth: &sandboxv1.RegistryCredentialAuth_AwsRole{AwsRole: &sandboxv1.RegistryAWSRole{RoleArn: "arn:aws:iam::111111111111:role/pull"}},
		}},
		&sandboxv1.ListRegistryCredentialsRequest{},
		&sandboxv1.GetRegistryCredentialRequest{CredentialId: registryCredentialID},
		&sandboxv1.UpdateRegistryCredentialRequest{CredentialId: registryCredentialID, ExpectedRevision: 3, Auth: &sandboxv1.RegistryCredentialAuth{
			Auth: &sandboxv1.RegistryCredentialAuth_Basic{Basic: &sandboxv1.RegistryBasicAuth{Username: "robot", Password: "rotated"}},
		}},
		&sandboxv1.DeleteRegistryCredentialRequest{CredentialId: registryCredentialID, ExpectedRevision: 4},
		&sandboxv1.TestRegistryCredentialRequest{CredentialId: registryCredentialID, Image: "ghcr.io/acme/app"},
	}
	if len(handler.requests) != len(want) {
		t.Fatalf("requests = %d, want %d: %v", len(handler.requests), len(want), handler.requests)
	}
	for i := range want {
		if !proto.Equal(handler.requests[i], want[i]) {
			t.Fatalf("request %d = %v, want %v", i, handler.requests[i], want[i])
		}
	}
}

func TestRegistryCredentialAuthNeverPrintsTheSecret(t *testing.T) {
	t.Parallel()

	auth := RegistryBasicAuth("robot", "hunter2")
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		if got := fmt.Sprintf(format, auth); strings.Contains(got, "hunter2") {
			t.Fatalf("%s printed the secret: %s", format, got)
		}
	}
	if _, err := (RegistryCredentialAuth{}).toProto(); err == nil {
		t.Fatal("a zero RegistryCredentialAuth must be refused before the request")
	}
}

func TestFromContainerImageSetsTheCredential(t *testing.T) {
	t.Parallel()

	image := mustSpecProto(t, NewTemplateSpec().FromContainerImage("ghcr.io/acme/app", ContainerImageOptions{Credential: " " + registryCredentialID + " "})).
		GetBase().GetContainerImage()
	if image.GetCredentialId() != registryCredentialID {
		t.Fatalf("credential_id = %q", image.GetCredentialId())
	}
	if got := mustSpecProto(t, NewTemplateSpec().FromContainerImage("ubuntu:24.04")).GetBase().GetContainerImage().GetCredentialId(); got != "" {
		t.Fatalf("no credential must leave credential_id empty, got %q", got)
	}
}
