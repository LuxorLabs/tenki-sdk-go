package sandbox

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

func TestDeleteRegistryImageVersion(t *testing.T) {
	t.Parallel()

	const (
		imageID    = "01900000-0000-7000-8000-000000000001"
		snapshotID = "01900000-0000-7000-8000-000000000002"
	)

	handler := &controlHandler{}
	handler.deleteRegistryImageVersionFn = func(req *connect.Request[sandboxv1.DeleteRegistryImageVersionRequest]) (*connect.Response[sandboxv1.DeleteRegistryImageVersionResponse], error) {
		if req.Msg.ImageId != imageID {
			t.Fatalf("image_id = %q, want %q", req.Msg.ImageId, imageID)
		}
		if req.Msg.SnapshotId != snapshotID {
			t.Fatalf("snapshot_id = %q, want %q", req.Msg.SnapshotId, snapshotID)
		}
		return connect.NewResponse(&sandboxv1.DeleteRegistryImageVersionResponse{
			ImageId:    req.Msg.ImageId,
			SnapshotId: req.Msg.SnapshotId,
		}), nil
	}

	result, err := newControlTestClient(t, handler).DeleteRegistryImageVersion(
		context.Background(),
		"  "+imageID+"  ",
		"  "+snapshotID+"  ",
	)
	if err != nil {
		t.Fatalf("DeleteRegistryImageVersion: %v", err)
	}
	if result.ImageID != imageID {
		t.Fatalf("result image ID = %q, want %q", result.ImageID, imageID)
	}
	if result.SnapshotID != snapshotID {
		t.Fatalf("result snapshot ID = %q, want %q", result.SnapshotID, snapshotID)
	}
}

func TestDeleteRegistryImageVersionMapsErrors(t *testing.T) {
	tests := []struct {
		name    string
		code    connect.Code
		message string
		want    error
	}{
		{
			name:    "permission denied",
			code:    connect.CodePermissionDenied,
			message: "registry image edit denied",
			want:    ErrPermissionDenied,
		},
		{
			name:    "registry image not found",
			code:    connect.CodeNotFound,
			message: "registry image version not found",
			want:    ErrRegistryImageNotFound,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			handler := &controlHandler{}
			handler.deleteRegistryImageVersionFn = func(*connect.Request[sandboxv1.DeleteRegistryImageVersionRequest]) (*connect.Response[sandboxv1.DeleteRegistryImageVersionResponse], error) {
				return nil, connect.NewError(tc.code, errors.New(tc.message))
			}

			_, err := newControlTestClient(t, handler).DeleteRegistryImageVersion(
				context.Background(),
				"01900000-0000-7000-8000-000000000001",
				"01900000-0000-7000-8000-000000000002",
			)
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestLooksLikeUUIDKeepsGeneratedImageRefsAsRefs(t *testing.T) {
	t.Parallel()

	for value, want := range map[string]bool{
		"018f26e2-2ed4-7b3d-8000-c38ab60d91c6": true,
		"018F26E2-2ED4-7B3D-8000-C38AB60D91C6": true,
		"work1/image-alpine-3-19-87dddae56e14": false,
		"pub/polyglot:prod":                    false,
	} {
		if got := looksLikeUUID(value); got != want {
			t.Errorf("looksLikeUUID(%q) = %v, want %v", value, got, want)
		}
	}
}
