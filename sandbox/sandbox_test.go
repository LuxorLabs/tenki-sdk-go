package sandbox

import (
	"context"
	"strings"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"pgregory.net/rapid"
)

func Test_deriveGatewayAddress_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		host := rapid.StringMatching("[a-z]{1,20}").Filter(func(label string) bool { return label != "api" && label != "app" }).Draw(t, "host") + ".example"
		prefix := rapid.SampledFrom([]string{"api.", "app.", ""}).Draw(t, "prefix")
		if got := deriveGatewayAddress("https://user:private@" + strings.ToUpper(prefix+host) + ":8443/path?token=private"); got != "https://sandbox-gateway."+host+":8443" {
			t.Fatalf("gateway %q", got)
		}
	})
}

func Test_deriveGatewayAddress(t *testing.T) {
	t.Parallel()

	type gatewayCase struct {
		name    string
		baseURL string
		want    string
	}
	tests := []gatewayCase{
		{
			name:    "api host maps to sandbox gateway",
			baseURL: "https://api.tenki.cloud",
			want:    "https://sandbox-gateway.tenki.cloud",
		},
		{
			name:    "luxor api host maps to sandbox gateway",
			baseURL: "https://api.luxor.ai",
			want:    "https://sandbox-gateway.luxor.ai",
		},
		{
			name:    "app host maps to sandbox gateway",
			baseURL: "https://app.tenki.cloud",
			want:    "https://sandbox-gateway.tenki.cloud",
		},
		{
			name:    "multi-level host keeps suffix",
			baseURL: "https://api.staging.example.com",
			want:    "https://sandbox-gateway.staging.example.com",
		},
		{
			name:    "host keeps scheme and port",
			baseURL: "https://api.example.com:4443",
			want:    "https://sandbox-gateway.example.com:4443",
		},
		{
			name:    "non api host still prefixes sandbox gateway",
			baseURL: "https://tenki.example",
			want:    "https://sandbox-gateway.tenki.example",
		},
	}

	for _, tt := range loadParityVectors(t).Gateways {
		tests = append(tests, gatewayCase{tt.Host, tt.URL, "https://" + tt.Host})
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := deriveGatewayAddress(tt.baseURL); got != tt.want {
				t.Fatalf("deriveGatewayAddress(%q) = %q, want %q", tt.baseURL, got, tt.want)
			}
		})
	}
}

func TestList(t *testing.T) {
	t.Parallel()

	h := &controlHandler{}
	h.listWorkspaceSandboxesFn = func(req *connect.Request[sandboxv1.ListWorkspaceSandboxesRequest]) (*connect.Response[sandboxv1.ListWorkspaceSandboxesResponse], error) {
		if req.Msg.GetWorkspaceId() != "" {
			t.Fatalf("unexpected workspace_id: %q", req.Msg.GetWorkspaceId())
		}
		if req.Msg.GetPageToken() == "next" {
			return connect.NewResponse(&sandboxv1.ListWorkspaceSandboxesResponse{
				Sessions: []*sandboxv1.SandboxSession{{Id: "sess-002", WorkspaceId: "ws-001"}},
			}), nil
		}
		return connect.NewResponse(&sandboxv1.ListWorkspaceSandboxesResponse{
			Sessions: []*sandboxv1.SandboxSession{
				{Id: "sess-001", WorkspaceId: "ws-001"},
			},
			NextPageToken: "next",
		}), nil
	}

	client := newControlTestClient(t, h)
	sessions, err := client.List(context.Background())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(sessions) != 2 || sessions[0].ID != "sess-001" || sessions[1].ID != "sess-002" {
		t.Fatalf("unexpected sessions: %#v", sessions)
	}
}

func TestListSupportsExplicitWorkspaceScopeForServiceCredentials(t *testing.T) {
	t.Parallel()

	h := &controlHandler{}
	h.listWorkspaceSandboxesFn = func(req *connect.Request[sandboxv1.ListWorkspaceSandboxesRequest]) (*connect.Response[sandboxv1.ListWorkspaceSandboxesResponse], error) {
		if req.Msg.GetWorkspaceId() != "ws-001" {
			t.Fatalf("unexpected workspace_id: %q", req.Msg.GetWorkspaceId())
		}
		return connect.NewResponse(&sandboxv1.ListWorkspaceSandboxesResponse{}), nil
	}

	client := newControlTestClient(t, h)
	if _, err := client.List(context.Background(), WithWorkspaceID("ws-001")); err != nil {
		t.Fatalf("List: %v", err)
	}
}

func TestListIncludeTerminated(t *testing.T) {
	t.Parallel()

	var got bool
	h := &controlHandler{}
	h.listWorkspaceSandboxesFn = func(req *connect.Request[sandboxv1.ListWorkspaceSandboxesRequest]) (*connect.Response[sandboxv1.ListWorkspaceSandboxesResponse], error) {
		got = req.Msg.GetIncludeTerminated()
		return connect.NewResponse(&sandboxv1.ListWorkspaceSandboxesResponse{}), nil
	}

	client := newControlTestClient(t, h)
	if _, err := client.List(context.Background(), WithIncludeTerminated(true)); err != nil {
		t.Fatalf("List: %v", err)
	}
	if !got {
		t.Fatal("WithIncludeTerminated not forwarded on List")
	}
}

func TestListOmitsTerminatedByDefault(t *testing.T) {
	t.Parallel()

	h := &controlHandler{}
	h.listWorkspaceSandboxesFn = func(req *connect.Request[sandboxv1.ListWorkspaceSandboxesRequest]) (*connect.Response[sandboxv1.ListWorkspaceSandboxesResponse], error) {
		if req.Msg.GetIncludeTerminated() {
			t.Fatal("include_terminated should default to false")
		}
		return connect.NewResponse(&sandboxv1.ListWorkspaceSandboxesResponse{}), nil
	}

	client := newControlTestClient(t, h)
	if _, err := client.List(context.Background()); err != nil {
		t.Fatalf("List: %v", err)
	}
}
