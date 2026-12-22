package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
)

type parityVectors struct {
	Commands []struct {
		Count int
		Valid bool
	} `json:"commands"`
	StepNames []struct {
		Count int
		Valid bool
	} `json:"step_names"`
	Backoff []struct {
		Attempt int
		Base    int
	} `json:"backoff"`
	Gateways []struct {
		URL  string
		Host string
	} `json:"gateways"`
	Reasons []struct {
		Reason string
		Cause  string
	} `json:"reasons"`
	GitFailures []struct {
		Stderr    string
		Retryable bool
	} `json:"git_failures"`
	Output []struct {
		Text  string
		Limit int
		Kept  int
	} `json:"output"`

	SecretFilePaths []struct {
		Name  string `json:"name"`
		Path  string `json:"path"`
		Valid bool   `json:"valid"`
	} `json:"secret_file_paths"`
	SecretFileNames []struct {
		Name    string   `json:"name"`
		Content string   `json:"content"`
		Names   []string `json:"names"`
	} `json:"secret_file_names"`
	FailedPreconditions []struct {
		Message string `json:"message"`
		Error   string `json:"error"`
	} `json:"failed_preconditions"`
	TemplateSpecVersions []struct {
		Name  string `json:"name"`
		Spec  string `json:"spec"`
		Valid bool   `json:"valid"`
	} `json:"template_spec_versions"`
	CreateBases []struct {
		FromBaseImage string `json:"from_base_image"`
		Valid         bool   `json:"valid"`
	} `json:"create_bases"`
	RunTimeoutMs []struct {
		Name      string `json:"name"`
		TimeoutNs *int64 `json:"timeout_ns"`
		Want      uint32 `json:"want"`
	} `json:"run_timeout_ms"`
}

func loadParityVectors(t *testing.T) parityVectors {
	t.Helper()
	raw, err := os.ReadFile("testdata/parity_vectors.json")
	if err != nil {
		t.Fatalf("read parity vectors: %v", err)
	}
	var vectors parityVectors
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatalf("decode parity vectors: %v", err)
	}
	return vectors
}

func newControlTestClient(t *testing.T, handler sandboxv1connect.SandboxServiceHandler) *Client {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(sandboxv1connect.NewSandboxServiceHandler(handler))
	server := httptest.NewUnstartedServer(mux)
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	client, err := New(WithAuthToken("tk_test_api_key"), WithBaseURL(server.URL), WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return client
}

func newFileTestSession(t *testing.T, handler sandboxv1connect.SandboxSessionDataPlaneServiceHandler) *Session {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(sandboxv1connect.NewSandboxSessionDataPlaneServiceHandler(handler))
	server := h2cTestServer(mux)
	t.Cleanup(server.Close)
	session := newStreamTestSession(newControlTestClient(t, &controlHandler{}), server.URL)
	t.Cleanup(session.Release)
	return session
}

type controlHandler struct {
	sandboxv1connect.UnimplementedSandboxServiceHandler
	pauseSessionFn               func(*connect.Request[sandboxv1.PauseSessionRequest]) (*connect.Response[sandboxv1.PauseSessionResponse], error)
	resumeSessionFn              func(*connect.Request[sandboxv1.ResumeSessionRequest]) (*connect.Response[sandboxv1.ResumeSessionResponse], error)
	createPreviewURLFn           func(*connect.Request[sandboxv1.CreatePreviewUrlRequest]) (*connect.Response[sandboxv1.CreatePreviewUrlResponse], error)
	listPreviewURLsFn            func(*connect.Request[sandboxv1.ListPreviewUrlsRequest]) (*connect.Response[sandboxv1.ListPreviewUrlsResponse], error)
	listWorkspaceSandboxesFn     func(*connect.Request[sandboxv1.ListWorkspaceSandboxesRequest]) (*connect.Response[sandboxv1.ListWorkspaceSandboxesResponse], error)
	createVolumeFn               func(*connect.Request[sandboxv1.CreateVolumeRequest]) (*connect.Response[sandboxv1.CreateVolumeResponse], error)
	getSessionFn                 func(*connect.Request[sandboxv1.GetSessionRequest]) (*connect.Response[sandboxv1.GetSessionResponse], error)
	getVolumeFn                  func(*connect.Request[sandboxv1.GetVolumeRequest]) (*connect.Response[sandboxv1.GetVolumeResponse], error)
	listVolumesFn                func(*connect.Request[sandboxv1.ListVolumesRequest]) (*connect.Response[sandboxv1.ListVolumesResponse], error)
	deleteVolumeFn               func(*connect.Request[sandboxv1.DeleteVolumeRequest]) (*connect.Response[sandboxv1.DeleteVolumeResponse], error)
	resizeVolumeFn               func(*connect.Request[sandboxv1.ResizeVolumeRequest]) (*connect.Response[sandboxv1.ResizeVolumeResponse], error)
	attachVolumeFn               func(*connect.Request[sandboxv1.AttachVolumeRequest]) (*connect.Response[sandboxv1.AttachVolumeResponse], error)
	detachVolumeFn               func(*connect.Request[sandboxv1.DetachVolumeRequest]) (*connect.Response[sandboxv1.DetachVolumeResponse], error)
	createTemplateFn             func(*connect.Request[sandboxv1.CreateTemplateRequest]) (*connect.Response[sandboxv1.CreateTemplateResponse], error)
	getTemplateFn                func(*connect.Request[sandboxv1.GetTemplateRequest]) (*connect.Response[sandboxv1.GetTemplateResponse], error)
	listTemplatesFn              func(*connect.Request[sandboxv1.ListTemplatesRequest]) (*connect.Response[sandboxv1.ListTemplatesResponse], error)
	updateTemplateFn             func(*connect.Request[sandboxv1.UpdateTemplateRequest]) (*connect.Response[sandboxv1.UpdateTemplateResponse], error)
	deleteTemplateFn             func(*connect.Request[sandboxv1.DeleteTemplateRequest]) (*connect.Response[sandboxv1.DeleteTemplateResponse], error)
	buildTemplateFn              func(*connect.Request[sandboxv1.BuildTemplateRequest]) (*connect.Response[sandboxv1.BuildTemplateResponse], error)
	getTemplateBuildFn           func(*connect.Request[sandboxv1.GetTemplateBuildRequest]) (*connect.Response[sandboxv1.GetTemplateBuildResponse], error)
	listActiveTemplateBuildsFn   func(*connect.Request[sandboxv1.ListActiveTemplateBuildsRequest]) (*connect.Response[sandboxv1.ListActiveTemplateBuildsResponse], error)
	cancelTemplateBuildFn        func(*connect.Request[sandboxv1.CancelTemplateBuildRequest]) (*connect.Response[sandboxv1.CancelTemplateBuildResponse], error)
	createSessionFn              func(*connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error)
	getRegistryImageFn           func(*connect.Request[sandboxv1.GetRegistryImageRequest]) (*connect.Response[sandboxv1.GetRegistryImageResponse], error)
	resolveRegistryRefFn         func(*connect.Request[sandboxv1.ResolveRegistryRefRequest]) (*connect.Response[sandboxv1.ResolveRegistryRefResponse], error)
	createSnapshotFn             func(*connect.Request[sandboxv1.CreateSnapshotRequest]) (*connect.Response[sandboxv1.CreateSnapshotResponse], error)
	listSessionSnapshotsFn       func(*connect.Request[sandboxv1.ListSessionSnapshotsRequest]) (*connect.Response[sandboxv1.ListSessionSnapshotsResponse], error)
	listDanglingSnapshotsFn      func(*connect.Request[sandboxv1.ListDanglingSnapshotsRequest]) (*connect.Response[sandboxv1.ListDanglingSnapshotsResponse], error)
	listWorkspaceSnapshotsFn     func(*connect.Request[sandboxv1.ListWorkspaceSnapshotsRequest]) (*connect.Response[sandboxv1.ListWorkspaceSnapshotsResponse], error)
	getSnapshotFn                func(*connect.Request[sandboxv1.GetSnapshotRequest]) (*connect.Response[sandboxv1.GetSnapshotResponse], error)
	deleteRegistryImageVersionFn func(*connect.Request[sandboxv1.DeleteRegistryImageVersionRequest]) (*connect.Response[sandboxv1.DeleteRegistryImageVersionResponse], error)
}

func (h *controlHandler) CreatePreviewUrl(_ context.Context, req *connect.Request[sandboxv1.CreatePreviewUrlRequest]) (*connect.Response[sandboxv1.CreatePreviewUrlResponse], error) {
	if h.createPreviewURLFn == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
	}
	return h.createPreviewURLFn(req)
}

func (h *controlHandler) ListPreviewUrls(_ context.Context, req *connect.Request[sandboxv1.ListPreviewUrlsRequest]) (*connect.Response[sandboxv1.ListPreviewUrlsResponse], error) {
	if h.listPreviewURLsFn == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
	}
	return h.listPreviewURLsFn(req)
}

func (h *controlHandler) ListWorkspaceSandboxes(_ context.Context, req *connect.Request[sandboxv1.ListWorkspaceSandboxesRequest]) (*connect.Response[sandboxv1.ListWorkspaceSandboxesResponse], error) {
	if h.listWorkspaceSandboxesFn != nil {
		return h.listWorkspaceSandboxesFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) GetSession(_ context.Context, req *connect.Request[sandboxv1.GetSessionRequest]) (*connect.Response[sandboxv1.GetSessionResponse], error) {
	if h.getSessionFn != nil {
		return h.getSessionFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) CreateVolume(_ context.Context, req *connect.Request[sandboxv1.CreateVolumeRequest]) (*connect.Response[sandboxv1.CreateVolumeResponse], error) {
	if h.createVolumeFn != nil {
		return h.createVolumeFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) GetVolume(_ context.Context, req *connect.Request[sandboxv1.GetVolumeRequest]) (*connect.Response[sandboxv1.GetVolumeResponse], error) {
	if h.getVolumeFn != nil {
		return h.getVolumeFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) ListVolumes(_ context.Context, req *connect.Request[sandboxv1.ListVolumesRequest]) (*connect.Response[sandboxv1.ListVolumesResponse], error) {
	if h.listVolumesFn != nil {
		return h.listVolumesFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) DeleteVolume(_ context.Context, req *connect.Request[sandboxv1.DeleteVolumeRequest]) (*connect.Response[sandboxv1.DeleteVolumeResponse], error) {
	if h.deleteVolumeFn != nil {
		return h.deleteVolumeFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) ResizeVolume(_ context.Context, req *connect.Request[sandboxv1.ResizeVolumeRequest]) (*connect.Response[sandboxv1.ResizeVolumeResponse], error) {
	if h.resizeVolumeFn != nil {
		return h.resizeVolumeFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) AttachVolume(_ context.Context, req *connect.Request[sandboxv1.AttachVolumeRequest]) (*connect.Response[sandboxv1.AttachVolumeResponse], error) {
	if h.attachVolumeFn != nil {
		return h.attachVolumeFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) DetachVolume(_ context.Context, req *connect.Request[sandboxv1.DetachVolumeRequest]) (*connect.Response[sandboxv1.DetachVolumeResponse], error) {
	if h.detachVolumeFn != nil {
		return h.detachVolumeFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) CreateTemplate(_ context.Context, req *connect.Request[sandboxv1.CreateTemplateRequest]) (*connect.Response[sandboxv1.CreateTemplateResponse], error) {
	if h.createTemplateFn != nil {
		return h.createTemplateFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) GetTemplate(_ context.Context, req *connect.Request[sandboxv1.GetTemplateRequest]) (*connect.Response[sandboxv1.GetTemplateResponse], error) {
	if h.getTemplateFn != nil {
		return h.getTemplateFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) ListTemplates(_ context.Context, req *connect.Request[sandboxv1.ListTemplatesRequest]) (*connect.Response[sandboxv1.ListTemplatesResponse], error) {
	if h.listTemplatesFn != nil {
		return h.listTemplatesFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) UpdateTemplate(_ context.Context, req *connect.Request[sandboxv1.UpdateTemplateRequest]) (*connect.Response[sandboxv1.UpdateTemplateResponse], error) {
	if h.updateTemplateFn != nil {
		return h.updateTemplateFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) DeleteTemplate(_ context.Context, req *connect.Request[sandboxv1.DeleteTemplateRequest]) (*connect.Response[sandboxv1.DeleteTemplateResponse], error) {
	if h.deleteTemplateFn != nil {
		return h.deleteTemplateFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) BuildTemplate(_ context.Context, req *connect.Request[sandboxv1.BuildTemplateRequest]) (*connect.Response[sandboxv1.BuildTemplateResponse], error) {
	if h.buildTemplateFn != nil {
		return h.buildTemplateFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) GetTemplateBuild(_ context.Context, req *connect.Request[sandboxv1.GetTemplateBuildRequest]) (*connect.Response[sandboxv1.GetTemplateBuildResponse], error) {
	if h.getTemplateBuildFn != nil {
		return h.getTemplateBuildFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) ListActiveTemplateBuilds(_ context.Context, req *connect.Request[sandboxv1.ListActiveTemplateBuildsRequest]) (*connect.Response[sandboxv1.ListActiveTemplateBuildsResponse], error) {
	if h.listActiveTemplateBuildsFn != nil {
		return h.listActiveTemplateBuildsFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) CancelTemplateBuild(_ context.Context, req *connect.Request[sandboxv1.CancelTemplateBuildRequest]) (*connect.Response[sandboxv1.CancelTemplateBuildResponse], error) {
	if h.cancelTemplateBuildFn != nil {
		return h.cancelTemplateBuildFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) CreateSession(_ context.Context, req *connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
	if h.createSessionFn != nil {
		return h.createSessionFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) GetRegistryImage(_ context.Context, req *connect.Request[sandboxv1.GetRegistryImageRequest]) (*connect.Response[sandboxv1.GetRegistryImageResponse], error) {
	if h.getRegistryImageFn != nil {
		return h.getRegistryImageFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) ResolveRegistryRef(_ context.Context, req *connect.Request[sandboxv1.ResolveRegistryRefRequest]) (*connect.Response[sandboxv1.ResolveRegistryRefResponse], error) {
	if h.resolveRegistryRefFn != nil {
		return h.resolveRegistryRefFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) GetSnapshot(_ context.Context, req *connect.Request[sandboxv1.GetSnapshotRequest]) (*connect.Response[sandboxv1.GetSnapshotResponse], error) {
	if h.getSnapshotFn != nil {
		return h.getSnapshotFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) CreateSnapshot(_ context.Context, req *connect.Request[sandboxv1.CreateSnapshotRequest]) (*connect.Response[sandboxv1.CreateSnapshotResponse], error) {
	if h.createSnapshotFn != nil {
		return h.createSnapshotFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) ListSessionSnapshots(_ context.Context, req *connect.Request[sandboxv1.ListSessionSnapshotsRequest]) (*connect.Response[sandboxv1.ListSessionSnapshotsResponse], error) {
	if h.listSessionSnapshotsFn != nil {
		return h.listSessionSnapshotsFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) ListDanglingSnapshots(_ context.Context, req *connect.Request[sandboxv1.ListDanglingSnapshotsRequest]) (*connect.Response[sandboxv1.ListDanglingSnapshotsResponse], error) {
	if h.listDanglingSnapshotsFn != nil {
		return h.listDanglingSnapshotsFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) ListWorkspaceSnapshots(_ context.Context, req *connect.Request[sandboxv1.ListWorkspaceSnapshotsRequest]) (*connect.Response[sandboxv1.ListWorkspaceSnapshotsResponse], error) {
	if h.listWorkspaceSnapshotsFn != nil {
		return h.listWorkspaceSnapshotsFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) DeleteRegistryImageVersion(
	_ context.Context,
	req *connect.Request[sandboxv1.DeleteRegistryImageVersionRequest],
) (*connect.Response[sandboxv1.DeleteRegistryImageVersionResponse], error) {
	if h.deleteRegistryImageVersionFn != nil {
		return h.deleteRegistryImageVersionFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) PauseSession(_ context.Context, req *connect.Request[sandboxv1.PauseSessionRequest]) (*connect.Response[sandboxv1.PauseSessionResponse], error) {
	if h.pauseSessionFn != nil {
		return h.pauseSessionFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}

func (h *controlHandler) ResumeSession(_ context.Context, req *connect.Request[sandboxv1.ResumeSessionRequest]) (*connect.Response[sandboxv1.ResumeSessionResponse], error) {
	if h.resumeSessionFn != nil {
		return h.resumeSessionFn(req)
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("not implemented"))
}
