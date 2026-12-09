package sandbox

import (
	"testing"

	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

func TestPreviewURLFromProtoSurfacesWildcard(t *testing.T) {
	t.Parallel()

	wildcard := true
	status := sandboxv1.WildcardStatus_WILDCARD_STATUS_FAILED
	reason := "certificate issuance failed"
	proto := &sandboxv1.PreviewUrl{
		Id:                   "pu-1",
		Slug:                 "demo",
		Wildcard:             &wildcard,
		WildcardStatus:       &status,
		WildcardStatusReason: &reason,
	}

	got := previewURLFromProto(proto)
	if got == nil {
		t.Fatal("previewURLFromProto returned nil")
	}
	if !got.Wildcard {
		t.Fatalf("Wildcard = false, want true")
	}
	if got.WildcardStatus != WildcardStatusFailed {
		t.Fatalf("WildcardStatus = %q, want %q", got.WildcardStatus, WildcardStatusFailed)
	}
	if got.WildcardStatusReason != reason {
		t.Fatalf("WildcardStatusReason = %q, want %q", got.WildcardStatusReason, reason)
	}
}
