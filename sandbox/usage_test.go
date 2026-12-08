package sandbox

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
)

type usageHandler struct {
	sandboxv1connect.UnimplementedSandboxServiceHandler
	workspaceID string
}

func (h *usageHandler) GetWorkspaceSandboxUsage(
	_ context.Context, req *connect.Request[sandboxv1.GetWorkspaceSandboxUsageRequest],
) (*connect.Response[sandboxv1.GetWorkspaceSandboxUsageResponse], error) {
	h.workspaceID = req.Msg.GetWorkspaceId()
	vcpus, memory := int64(250), int64(500)<<30
	return connect.NewResponse(&sandboxv1.GetWorkspaceSandboxUsageResponse{
		Limits: []*sandboxv1.WorkspaceSandboxUsageLimit{
			{
				Key:     "max_concurrent_vcpus",
				Label:   "Concurrent vCPUs",
				Unit:    sandboxv1.SandboxUsageUnit_SANDBOX_USAGE_UNIT_COUNT,
				Current: 12,
				Max:     &vcpus,
			},
			{
				Key:     "max_concurrent_memory",
				Label:   "Concurrent memory",
				Unit:    sandboxv1.SandboxUsageUnit_SANDBOX_USAGE_UNIT_BYTES,
				Current: 24 << 30,
				Max:     &memory,
			},
			{Key: "max_concurrent_jobs", Label: "Active sessions", Current: 3},
		},
	}), nil
}

func TestGetUsageReportsConcurrentCompute(t *testing.T) {
	t.Parallel()

	handler := &usageHandler{}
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
	t.Cleanup(func() { _ = client.Close() })

	usage, err := client.GetUsage(context.Background())

	if err != nil {
		t.Fatalf("GetUsage: %v", err)
	}
	if handler.workspaceID != "" {
		t.Fatalf("workspace_id = %q, want unset so the key's workspace is used", handler.workspaceID)
	}
	vcpus, memory := int64(250), int64(500)<<30
	want := []WorkspaceUsageLimit{
		{Key: "max_concurrent_vcpus", Label: "Concurrent vCPUs", Unit: UsageUnitCount, Current: 12, Max: &vcpus},
		{Key: "max_concurrent_memory", Label: "Concurrent memory", Unit: UsageUnitBytes, Current: 24 << 30, Max: &memory},
		{Key: "max_concurrent_jobs", Label: "Active sessions", Unit: UsageUnitUnspecified, Current: 3},
	}
	if !reflect.DeepEqual(usage, want) {
		t.Fatalf("usage = %+v, want %+v", usage, want)
	}
}
