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

const futureEnumValue = 99

func TestRestrictedNetworkWarningCode(t *testing.T) {
	t.Parallel()

	got := sandboxWarningCodeFromProto(sandboxv1.SandboxWarningCode_SANDBOX_WARNING_CODE_RESTRICTED_NETWORK)
	if got != SandboxWarningCodeRestrictedNetwork {
		t.Fatalf("got %q, want %q", got, SandboxWarningCodeRestrictedNetwork)
	}
}

func exportedSessionFields(session *Session) map[string]any {
	fields := map[string]any{}
	value := reflect.ValueOf(session).Elem()
	for index := 0; index < value.NumField(); index++ {
		if field := value.Type().Field(index); field.IsExported() {
			fields[field.Name] = value.Field(index).Interface()
		}
	}
	return fields
}

func appliedSession(mutate func(*Session)) *Session {
	session := &Session{
		State: SessionStateUnspecified, Metadata: map[string]string{}, RuntimeState: RuntimeStateUnspecified,
		NetworkMode: NetworkModeUnspecified, NetworkRestrictionReason: NetworkRestrictionReasonUnspecified,
	}
	mutate(session)
	return session
}

func Test_Session_apply(t *testing.T) {
	t.Parallel()

	expiresAt := time.Unix(1_700_000_000, 0).UTC()
	tests := []struct {
		name  string
		proto *sandboxv1.SandboxSession
		want  *Session
	}{
		{
			name:  "When_an_older_server_sends_no_optional_fields_then_should_keep_defaults",
			proto: &sandboxv1.SandboxSession{Id: "session-1"},
			want:  appliedSession(func(s *Session) { s.ID = "session-1" }),
		},
		{
			name:  "When_the_session_has_a_pause_expiry_then_should_map_it",
			proto: &sandboxv1.SandboxSession{PauseExpiresAt: timestamppb.New(expiresAt)},
			want:  appliedSession(func(s *Session) { s.PauseExpiresAt = &expiresAt }),
		},
		{
			name:  "When_guest_control_is_denied_then_should_map_the_capability",
			proto: &sandboxv1.SandboxSession{GuestControlDenied: true},
			want:  appliedSession(func(s *Session) { s.GuestControlDenied = true }),
		},
		{
			name:  "When_the_session_keeps_zero_data_retention_then_should_map_it",
			proto: &sandboxv1.SandboxSession{ZeroDataRetention: true},
			want:  appliedSession(func(s *Session) { s.ZeroDataRetention = true }),
		},
		{
			name:  "When_the_server_returns_a_base_then_should_map_it",
			proto: &sandboxv1.SandboxSession{BaseImageId: "sandbox-v2"},
			want:  appliedSession(func(s *Session) { s.BaseImageID = "sandbox-v2" }),
		},
		{
			name:  "When_the_network_is_full_then_should_map_it",
			proto: &sandboxv1.SandboxSession{NetworkMode: sandboxv1.SessionNetworkMode_SESSION_NETWORK_MODE_FULL},
			want:  appliedSession(func(s *Session) { s.NetworkMode = NetworkModeFull }),
		},
		{
			name: "When_the_network_is_restricted_then_should_map_its_reason",
			proto: &sandboxv1.SandboxSession{
				NetworkMode:              sandboxv1.SessionNetworkMode_SESSION_NETWORK_MODE_RESTRICTED,
				NetworkRestrictionReason: sandboxv1.SessionNetworkRestrictionReason_SESSION_NETWORK_RESTRICTION_REASON_NEVER_PURCHASED,
			},
			want: appliedSession(func(s *Session) {
				s.NetworkMode, s.NetworkRestrictionReason = NetworkModeRestricted, NetworkRestrictionReasonNeverPurchased
			}),
		},
		{
			name:  "When_a_newer_server_sends_unknown_network_values_then_should_keep_them_unspecified",
			proto: &sandboxv1.SandboxSession{NetworkMode: futureEnumValue, NetworkRestrictionReason: futureEnumValue},
			want:  appliedSession(func(*Session) {}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := &Session{GuestControlDenied: true}

			got.apply(tt.proto)

			if want := exportedSessionFields(tt.want); !reflect.DeepEqual(exportedSessionFields(got), want) {
				t.Fatalf("got %#v, want %#v", exportedSessionFields(got), want)
			}
		})
	}
}

func Test_Session_copyFrom(t *testing.T) {
	t.Parallel()

	expiresAt := time.Unix(1_700_000_000, 0).UTC()
	tests := []struct {
		name  string
		other *Session
	}{
		{name: "When_the_other_session_is_empty_then_should_drop_stale_values", other: &Session{}},
		{
			name:  "When_the_other_session_is_paused_then_should_keep_its_pause_expiry",
			other: &Session{ID: "session-1", State: SessionStatePaused, PauseExpiresAt: &expiresAt},
		},
		{
			name:  "When_the_other_session_denies_guest_control_then_should_keep_the_capability",
			other: &Session{ID: "session-1", GuestControlDenied: true},
		},
		{
			name:  "When_the_other_session_keeps_zero_data_retention_then_should_keep_it",
			other: &Session{ID: "session-1", ZeroDataRetention: true},
		},
		{
			name:  "When_the_other_session_has_a_base_then_should_keep_it",
			other: &Session{ID: "session-1", BaseImageID: "sandbox-v2"},
		},
		{
			name: "When_the_other_session_has_a_restricted_network_then_should_keep_it",
			other: &Session{
				ID: "session-1", NetworkMode: NetworkModeRestricted, NetworkRestrictionReason: NetworkRestrictionReasonNeverPurchased,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := &Session{ID: "stale", PauseExpiresAt: &expiresAt, GuestControlDenied: true, ZeroDataRetention: true, BaseImageID: "stale"}

			got.copyFrom(tt.other)

			if want := exportedSessionFields(tt.other); !reflect.DeepEqual(exportedSessionFields(got), want) {
				t.Fatalf("got %#v, want %#v", exportedSessionFields(got), want)
			}
		})
	}
}
