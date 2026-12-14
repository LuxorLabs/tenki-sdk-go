package sandbox

import (
	"context"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

func TestPreviewURLRequestsInferWorkspace(t *testing.T) {
	t.Parallel()
	const workspaceID = "01900000-0000-7000-8000-0000000000aa"
	handler := &controlHandler{}
	handler.createPreviewURLFn = func(req *connect.Request[sandboxv1.CreatePreviewUrlRequest]) (*connect.Response[sandboxv1.CreatePreviewUrlResponse], error) {
		if req.Msg.GetWorkspaceId() != "" {
			t.Fatalf("unexpected workspace scope: %q", req.Msg.GetWorkspaceId())
		}
		return connect.NewResponse(&sandboxv1.CreatePreviewUrlResponse{PreviewUrl: &sandboxv1.PreviewUrl{Id: "preview-1", WorkspaceId: workspaceID}}), nil
	}
	handler.listPreviewURLsFn = func(req *connect.Request[sandboxv1.ListPreviewUrlsRequest]) (*connect.Response[sandboxv1.ListPreviewUrlsResponse], error) {
		if req.Msg.GetWorkspaceId() != "" {
			t.Fatalf("unexpected workspace scope: %q", req.Msg.GetWorkspaceId())
		}
		if req.Msg.GetPageToken() == "next" {
			return connect.NewResponse(&sandboxv1.ListPreviewUrlsResponse{
				PreviewUrls: []*sandboxv1.PreviewUrl{{Id: "preview-2", WorkspaceId: workspaceID}},
			}), nil
		}
		return connect.NewResponse(&sandboxv1.ListPreviewUrlsResponse{
			PreviewUrls:   []*sandboxv1.PreviewUrl{{Id: "preview-1", WorkspaceId: workspaceID}},
			NextPageToken: "next",
		}), nil
	}
	client := newControlTestClient(t, handler)
	if _, err := client.CreatePreviewURL(context.Background(), "demo", nil, nil); err != nil {
		t.Fatalf("create workspace preview URL: %v", err)
	}
	items, err := client.ListPreviewURLs(context.Background())
	if err != nil {
		t.Fatalf("list workspace preview URLs: %v", err)
	}
	if len(items) != 2 || items[0].ID != "preview-1" || items[1].ID != "preview-2" {
		t.Fatalf("unexpected preview URLs: %#v", items)
	}
}
