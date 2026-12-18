package sandbox

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
	"pgregory.net/rapid"
)

func Test_publicEgressAcknowledged_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ports := rapid.SliceOfN(rapid.Uint32Range(1, 8), 0, 8)
		requested := &PublicEgress{TCPPorts: ports.Draw(t, "tcp"), UDPPorts: ports.Draw(t, "udp")}
		actual := &PublicEgress{TCPPorts: ports.Draw(t, "actualTCP"), UDPPorts: ports.Draw(t, "actualUDP")}
		want := true
		for _, p := range actual.TCPPorts {
			want = want && slices.Contains(requested.TCPPorts, p)
		}
		for _, p := range actual.UDPPorts {
			want = want && slices.Contains(requested.UDPPorts, p)
		}
		if publicEgressAcknowledged(requested, actual) != want {
			t.Fatalf("requested %+v actual %+v", requested, actual)
		}
	})
}

func TestResolveDataPlaneRejectsSessionWithoutClient(t *testing.T) {
	_, err := (&Session{ID: "session-1"}).resolveDataPlane(context.Background(), false)
	if err == nil || err.Error() != "sandbox: nil session" {
		t.Fatalf("expected nil session error, got %v", err)
	}
}

func TestPublicEgressPresenceAndAcknowledgement(t *testing.T) {
	if publicEgressToProto(nil) != nil {
		t.Fatal("absent restriction must remain absent")
	}
	denied := publicEgressToProto(&PublicEgress{})
	if denied == nil {
		t.Fatal("deny-all must remain present")
	}
	if publicEgressAcknowledged(&PublicEgress{}, nil) {
		t.Fatal("missing server support must fail")
	}
	requested := &PublicEgress{TCPPorts: []uint32{80, 443}}
	if !publicEgressAcknowledged(requested, &PublicEgress{TCPPorts: []uint32{443}}) {
		t.Fatal("narrowed acknowledgement must pass")
	}
	if publicEgressAcknowledged(requested, &PublicEgress{TCPPorts: []uint32{22}}) {
		t.Fatal("wider acknowledgement must fail")
	}
	converted := publicEgressFromProto(publicEgressToProto(requested))
	if !reflect.DeepEqual(requested, converted) {
		t.Fatal("restriction must round trip")
	}
}

func TestPauseExpiresAtSurvivesRefresh(t *testing.T) {
	expiresAt := time.Unix(1_700_000_000, 0).UTC()
	paused := &Session{}
	paused.apply(&sandboxv1.SandboxSession{PauseExpiresAt: timestamppb.New(expiresAt)})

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

func TestGuestControlCapability(t *testing.T) {
	for _, denied := range []bool{false, true} {
		session := &Session{}
		session.apply(&sandboxv1.SandboxSession{GuestControlDenied: denied})
		if session.GuestControlDenied != denied {
			t.Fatal("capability lost during response mapping")
		}
		copy := &Session{}
		copy.copyFrom(session)
		if copy.GuestControlDenied != denied {
			t.Fatal("capability lost during refresh")
		}
		session.apply(&sandboxv1.SandboxSession{})
		if session.GuestControlDenied {
			t.Fatal("absent capability must retain legacy behavior")
		}
	}
}

const futureEnumValue = 99

func TestSessionNetworkMode(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		proto      *sandboxv1.SandboxSession
		wantMode   NetworkMode
		wantReason NetworkRestrictionReason
	}{
		"older server": {
			proto:    &sandboxv1.SandboxSession{Id: "session-1"},
			wantMode: NetworkModeUnspecified, wantReason: NetworkRestrictionReasonUnspecified,
		},
		"full": {
			proto:    &sandboxv1.SandboxSession{Id: "session-1", NetworkMode: sandboxv1.SessionNetworkMode_SESSION_NETWORK_MODE_FULL},
			wantMode: NetworkModeFull, wantReason: NetworkRestrictionReasonUnspecified,
		},
		"restricted": {
			proto: &sandboxv1.SandboxSession{
				Id: "session-1", NetworkMode: sandboxv1.SessionNetworkMode_SESSION_NETWORK_MODE_RESTRICTED,
				NetworkRestrictionReason: sandboxv1.SessionNetworkRestrictionReason_SESSION_NETWORK_RESTRICTION_REASON_NEVER_PURCHASED,
			},
			wantMode: NetworkModeRestricted, wantReason: NetworkRestrictionReasonNeverPurchased,
		},
		"newer server": {
			proto: &sandboxv1.SandboxSession{
				Id: "session-1", NetworkMode: futureEnumValue, NetworkRestrictionReason: futureEnumValue,
			},
			wantMode: NetworkModeUnspecified, wantReason: NetworkRestrictionReasonUnspecified,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session := newSession(nil, tc.proto)
			if session.NetworkMode != tc.wantMode || session.NetworkRestrictionReason != tc.wantReason {
				t.Fatalf("got %q/%q, want %q/%q", session.NetworkMode, session.NetworkRestrictionReason, tc.wantMode, tc.wantReason)
			}
			copied := newSession(nil, &sandboxv1.SandboxSession{Id: "session-1"})
			copied.copyFrom(session)
			if copied.NetworkMode != tc.wantMode || copied.NetworkRestrictionReason != tc.wantReason {
				t.Fatalf("copy got %q/%q, want %q/%q", copied.NetworkMode, copied.NetworkRestrictionReason, tc.wantMode, tc.wantReason)
			}
		})
	}
}

func TestRestrictedNetworkWarningCode(t *testing.T) {
	t.Parallel()

	got := sandboxWarningCodeFromProto(sandboxv1.SandboxWarningCode_SANDBOX_WARNING_CODE_RESTRICTED_NETWORK)
	if got != SandboxWarningCodeRestrictedNetwork {
		t.Fatalf("got %q, want %q", got, SandboxWarningCodeRestrictedNetwork)
	}
}

func Test_Session_apply(t *testing.T) {
	for _, tt := range []struct {
		name     string
		response *sandboxv1.SandboxSession
		want     bool
	}{
		{"When_server_omits_policy_then_should_default_off", &sandboxv1.SandboxSession{}, false},
		{"When_session_is_protected_then_should_preserve_policy", &sandboxv1.SandboxSession{ZeroDataRetention: true}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			session := &Session{ZeroDataRetention: !tt.want}
			session.apply(tt.response)
			refreshed := &Session{ZeroDataRetention: !tt.want}
			refreshed.copyFrom(session)
			if session.ZeroDataRetention != tt.want || refreshed.ZeroDataRetention != tt.want {
				t.Fatalf("policy after apply and refresh = (%t, %t), want %t", session.ZeroDataRetention, refreshed.ZeroDataRetention, tt.want)
			}
		})
	}
}
