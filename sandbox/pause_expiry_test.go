package sandbox

import (
	"testing"
	"time"

	pb "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestPauseExpiresAtSurvivesRefresh(t *testing.T) {
	expiresAt := time.Unix(1_700_000_000, 0).UTC()
	paused := &Session{}
	paused.apply(&pb.SandboxSession{PauseExpiresAt: timestamppb.New(expiresAt)})

	refreshed := &Session{}
	refreshed.copyFrom(paused)
	if refreshed.PauseExpiresAt == nil || !refreshed.PauseExpiresAt.Equal(expiresAt) {
		t.Fatalf("PauseExpiresAt = %v after refresh, want %v", refreshed.PauseExpiresAt, expiresAt)
	}

	refreshed.copyFrom(&Session{})
	if refreshed.PauseExpiresAt != nil {
		t.Fatal("a resumed session must drop the stale pause expiry")
	}
}
