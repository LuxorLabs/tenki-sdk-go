package sandbox

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
	"google.golang.org/protobuf/proto"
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

type baseImageDefaultsHandler struct {
	sandboxv1connect.UnimplementedSandboxServiceHandler
	err         error
	workspaceID string
}

func (h *baseImageDefaultsHandler) GetBaseImageDefaults(
	_ context.Context, req *connect.Request[sandboxv1.GetBaseImageDefaultsRequest],
) (*connect.Response[sandboxv1.GetBaseImageDefaultsResponse], error) {
	h.workspaceID = req.Msg.GetWorkspaceId()
	if h.err != nil {
		return nil, h.err
	}
	return connect.NewResponse(&sandboxv1.GetBaseImageDefaultsResponse{
		Defaults: &sandboxv1.BaseImageDefaults{
			WorkspaceId: "ws-1", BaseImageVersion: "v1", BaseImageId: "sandbox", User: "tenki", Workdir: "/home/tenki",
			AvailableBaseImageVersions: []string{"v1", "v2"},
			Template: &sandboxv1.TemplateBaseImageDefaults{
				BaseImageVersion: "v2", BaseImageId: "sandbox-v2", SpecVersion: "sandbox.template.v1",
				User: "sandbox", Workdir: "/home/sandbox", GitWorkdir: "/home/sandbox/app",
			},
		},
		Warnings: []*sandboxv1.SandboxWarning{{
			Code: sandboxv1.SandboxWarningCode_SANDBOX_WARNING_CODE_BASE_IMAGE_V1_DEPRECATED, Message: "base v1 is deprecated",
		}},
	}), nil
}

func Test_Client_GetBaseImageDefaults(t *testing.T) {
	t.Parallel()

	type result struct {
		defaults    *BaseImageDefaults
		workspaceID string
		err         string
	}
	tests := []struct {
		name        string
		workspaceID string
		err         error
		want        result
	}{
		{
			name:        "When_the_server_refuses_then_should_return_the_mapped_error",
			workspaceID: " ws-1 ",
			err:         connect.NewError(connect.CodePermissionDenied, errors.New("not a member of this workspace")),
			want:        result{workspaceID: "ws-1", err: "sandbox: permission denied: not a member of this workspace"},
		},
		{
			name: "When_the_workspace_has_defaults_then_should_return_them_with_the_warnings",
			want: result{defaults: &BaseImageDefaults{
				WorkspaceID: "ws-1", BaseImageVersion: "v1", BaseImageID: "sandbox", User: "tenki", Workdir: "/home/tenki",
				AvailableBaseImageVersions: []string{"v1", "v2"},
				Template: TemplateBaseImageDefaults{
					BaseImageVersion: "v2", BaseImageID: "sandbox-v2", SpecVersion: "sandbox.template.v1",
					User: "sandbox", Workdir: "/home/sandbox", GitWorkdir: "/home/sandbox/app",
				},
				Warnings: []SandboxWarning{{Code: SandboxWarningCodeBaseImageV1Deprecated, Message: "base v1 is deprecated"}},
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			handler := &baseImageDefaultsHandler{err: tt.err}
			mux := http.NewServeMux()
			mux.Handle(sandboxv1connect.NewSandboxServiceHandler(handler))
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
			t.Cleanup(func() {
				if err := client.Close(); err != nil {
					t.Errorf("close client: %v", err)
				}
			})

			defaults, err := client.GetBaseImageDefaults(context.Background(), tt.workspaceID)

			got := result{defaults: defaults, workspaceID: handler.workspaceID}
			if err != nil {
				got.err = err.Error()
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("GetBaseImageDefaults() = %+v (%+v), want %+v (%+v)", got, got.defaults, tt.want, tt.want.defaults)
			}
		})
	}
}

func Test_Client_Create(t *testing.T) {
	t.Parallel()

	request := func(fromBaseImage string) *sandboxv1.CreateSessionRequest {
		allow, cpu, memory, disk, workspace := true, int32(2), int32(4096), int32(5), "ws-1"
		req := &sandboxv1.CreateSessionRequest{
			OwnerType: defaultCreateOwnerType, OwnerId: defaultCreateOwnerID, AllowInbound: &allow, AllowOutbound: &allow,
			CpuCores: &cpu, MemoryMb: &memory, DiskSizeGb: &disk, WorkspaceId: &workspace,
		}
		if fromBaseImage != "" {
			req.BaseImageVersion = &fromBaseImage
		}
		return req
	}
	type testCase struct {
		name            string
		opts            []CreateOption
		wantRequest     *sandboxv1.CreateSessionRequest
		wantBaseImageID string
		wantErr         string
	}
	conflict := "sandbox: from base image cannot be combined with image, container image, snapshot, or template spec"
	invalid := "sandbox: not a valid sandbox base version"
	tests := []testCase{
		{
			name:            "When_base_is_omitted_then_should_leave_from_base_image_unset",
			wantRequest:     request(""),
			wantBaseImageID: "sandbox-v2",
		},
		{
			name:            "When_base_has_surrounding_space_then_should_send_it_trimmed",
			opts:            []CreateOption{FromBaseImage(" v2 ")},
			wantRequest:     request(BaseImageV2),
			wantBaseImageID: "sandbox-v2",
		},
		{
			name:    "When_base_is_combined_with_an_image_then_should_return_error",
			opts:    []CreateOption{FromBaseImage(BaseImageV2), WithImage("acme/app:latest")},
			wantErr: conflict,
		},
		{
			name:    "When_base_is_combined_with_a_snapshot_then_should_return_error",
			opts:    []CreateOption{FromBaseImage(BaseImageV2), WithSnapshot("snap-1")},
			wantErr: conflict,
		},
		{
			name:    "When_a_direct_runtime_has_a_malformed_base_then_should_return_error",
			opts:    []CreateOption{WithDirectRuntime(NewTemplateSpec().FromBaseImage("V2").Start("npm start"))},
			wantErr: "sandbox: template spec invalid: base: " + baseNameViolation,
		},
		{
			name:    "When_a_direct_runtime_sets_a_base_then_should_point_to_FromBaseImage",
			opts:    []CreateOption{FromBaseImage(BaseImageV2), WithDirectRuntime(NewTemplateSpec().FromBaseImage(BaseImageV2).Start("npm start"))},
			wantErr: "sandbox: direct runtime accepts runtime settings only; configure the launch image, base (FromBaseImage) and resources on Create",
		},
		{
			name:    "When_base_is_combined_with_a_template_spec_then_should_return_error",
			opts:    []CreateOption{FromBaseImage(BaseImageV1), FromTemplateSpec("8d995c1c-8e24-4b3a-a8ab-a00316357385")},
			wantErr: conflict,
		},
	}
	for _, vector := range loadParityVectors(t).CreateBases {
		tc := testCase{name: "When_base_is_" + vector.FromBaseImage, opts: []CreateOption{FromBaseImage(vector.FromBaseImage)}}
		if vector.Valid {
			tc.name += "_then_should_send_it"
			tc.wantRequest, tc.wantBaseImageID = request(vector.FromBaseImage), "sandbox-v2"
		} else {
			tc.name += "_then_should_return_error"
			tc.wantErr = invalid
		}
		tests = append(tests, tc)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var gotRequest *sandboxv1.CreateSessionRequest
			h := &controlHandler{}
			h.createSessionFn = func(req *connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
				gotRequest = req.Msg
				return connect.NewResponse(&sandboxv1.CreateSessionResponse{Session: &sandboxv1.SandboxSession{
					Id: "session-1", State: sandboxv1.SessionState_SESSION_STATE_RUNNING, BaseImageId: "sandbox-v2",
					OwnerType: defaultCreateOwnerType, OwnerId: defaultCreateOwnerID,
				}}), nil
			}

			session, err := newControlTestClient(t, h).Create(context.Background(), append([]CreateOption{WithWorkspaceID("ws-1")}, tt.opts...)...)

			gotErr, gotBaseImageID := "", ""
			if err != nil {
				gotErr = err.Error()
			}
			if session != nil {
				gotBaseImageID = session.BaseImageID
			}
			if gotErr != tt.wantErr || gotBaseImageID != tt.wantBaseImageID || !proto.Equal(gotRequest, tt.wantRequest) {
				t.Fatalf("got (err=%q, base=%q, request=%v), want (err=%q, base=%q, request=%v)",
					gotErr, gotBaseImageID, gotRequest, tt.wantErr, tt.wantBaseImageID, tt.wantRequest)
			}
		})
	}
}
