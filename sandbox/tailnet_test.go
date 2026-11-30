package sandbox

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
	"google.golang.org/protobuf/proto"
)

type tailnetCaptureHandler struct {
	sandboxv1connect.UnimplementedSandboxServiceHandler
	request    *sandboxv1.TailnetAttachment
	disabled   bool
	terminated string
}

func (h *tailnetCaptureHandler) CreateSession(
	_ context.Context,
	req *connect.Request[sandboxv1.CreateSessionRequest],
) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
	h.request = req.Msg.GetTailnet()
	h.disabled = req.Msg.GetDisableTailnet()
	return connect.NewResponse(&sandboxv1.CreateSessionResponse{Session: &sandboxv1.SandboxSession{
		Id: "session-1", State: sandboxv1.SessionState_SESSION_STATE_RUNNING,
		TailnetStatus: &sandboxv1.TailnetStatus{
			Provider: "tailscale", State: "online", NodeId: "node-1", Fqdn: "sandbox.example.ts.net",
			Ips: []string{"100.64.0.1", "fd7a:115c:a1e0::1"}, Tags: []string{"tag:sandbox"},
			Owner: "tag:sandbox", Error: "approval pending", DeviceRetained: true,
		},
	}}), nil
}

func TestTypedTailnetExposureTerminatesOldAPIAllocation(t *testing.T) {
	handler := &tailnetCaptureHandler{}
	path, endpoint := sandboxv1connect.NewSandboxServiceHandler(handler)
	mux := http.NewServeMux()
	mux.Handle(path, endpoint)
	server := httptest.NewUnstartedServer(mux)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	client, err := New(WithAuthToken("tk_test"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	session, err := client.Create(t.Context(), WithWaitReady(false), WithTailnet(TailnetAttachment{AuthKey: NewTailnetAuthKey("sentinel"), ExposedPorts: []TailnetPort{{Port: 6081, Protocol: "udp"}}}))
	if err == nil || session != nil || handler.terminated == "" {
		t.Fatalf("unsupported API must terminate allocation: session=%v err=%v terminated=%q", session, err, handler.terminated)
	}
}

func TestTailnetDefaultOptOutIsSentWithoutCredentials(t *testing.T) {
	handler := &tailnetCaptureHandler{}
	path, endpoint := sandboxv1connect.NewSandboxServiceHandler(handler)
	mux := http.NewServeMux()
	mux.Handle(path, endpoint)
	server := httptest.NewUnstartedServer(mux)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	client, err := New(WithAuthToken("tk_test"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if _, err = client.Create(t.Context(), WithoutTailnet()); err != nil {
		t.Fatal(err)
	}
	if !handler.disabled || handler.request != nil {
		t.Fatal("opt-out must not send a tailnet credential")
	}
	_, err = client.Create(t.Context(), WithoutTailnet(), WithTailnet(TailnetAttachment{ProfileID: "11111111-1111-4111-8111-111111111111"}))
	if err == nil {
		t.Fatal("conflicting tailnet options accepted")
	}
}

func TestTailnetCreateRequestAndStatus(t *testing.T) {
	t.Parallel()
	handler := &tailnetCaptureHandler{}
	mux := http.NewServeMux()
	path, connectHandler := sandboxv1connect.NewSandboxServiceHandler(handler)
	mux.Handle(path, connectHandler)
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

	session, err := client.Create(context.Background(), WithTailnet(TailnetAttachment{
		AuthKey: NewTailnetAuthKey("tskey-auth-secret"), Hostname: "sandbox-1",
		Tags: []string{"tag:sandbox"}, Ephemeral: true, ControlURL: "https://control.example.com",
		ExitNode: "auto", AcceptRoutes: true, WakeOnConnect: true, ExposePorts: []uint32{3000, 8080},
		WaitForOnline: true, ExitPolicy: TailnetExitPolicyExitNodeManaged,
		EphemeralPausePolicy: TailnetEphemeralPausePolicyRecreateOnResume,
	}))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	want := &sandboxv1.TailnetAttachment{
		Provider: "tailscale", Hostname: "sandbox-1", Tags: []string{"tag:sandbox"}, Ephemeral: true,
		ControlUrl: "https://control.example.com", ExitNode: "auto", AcceptRoutes: true,
		WakeOnConnect: true, ExposePorts: []uint32{3000, 8080}, WaitForOnline: true,
		Credential:           &sandboxv1.TailnetAttachment_AuthKey{AuthKey: "tskey-auth-secret"},
		ExitPolicy:           sandboxv1.TailnetExitPolicy_TAILNET_EXIT_POLICY_EXIT_NODE_MANAGED,
		EphemeralPausePolicy: sandboxv1.TailnetEphemeralPausePolicy_TAILNET_EPHEMERAL_PAUSE_POLICY_RECREATE_ON_RESUME,
	}
	if !proto.Equal(handler.request, want) {
		t.Fatal("tailnet request mismatch")
	}
	if session.TailnetStatus == nil || session.TailnetStatus.State != TailnetStateOnline || session.TailnetStatus.NodeID != "node-1" {
		t.Fatalf("tailnet status = %+v", session.TailnetStatus)
	}
	if session.TailnetStatus.Provider != string(TailnetProviderTailscale) {
		t.Fatalf("tailnet provider = %q", session.TailnetStatus.Provider)
	}
	if session.TailnetStatus.FQDN != "sandbox.example.ts.net" || session.TailnetStatus.Owner != "tag:sandbox" {
		t.Fatalf("tailnet status = %+v", session.TailnetStatus)
	}
	if len(session.TailnetStatus.IPs) != 2 || len(session.TailnetStatus.Tags) != 1 {
		t.Fatalf("tailnet status = %+v", session.TailnetStatus)
	}
	if session.TailnetStatus.Error != "approval pending" || !session.TailnetStatus.DeviceRetained {
		t.Fatalf("tailnet status = %+v", session.TailnetStatus)
	}
}

func TestTailnetAuthKeyFormattingIsRedacted(t *testing.T) {
	t.Parallel()
	key := NewTailnetAuthKey("tskey-auth-secret")
	attachment := TailnetAttachment{AuthKey: key, Hostname: "sandbox-1"}
	encoded, err := json.Marshal(attachment)
	if err != nil {
		t.Fatalf("marshal attachment: %v", err)
	}
	for _, rendered := range []string{
		fmt.Sprint(key), fmt.Sprintf("%+v", key), fmt.Sprintf("%#v", key),
		fmt.Sprintf("%+v", attachment), fmt.Sprintf("%#v", attachment), string(encoded),
	} {
		if strings.Contains(rendered, "tskey-auth-secret") {
			t.Fatalf("formatted key contains credential: %q", rendered)
		}
	}
	if !strings.Contains(fmt.Sprint(key), "REDACTED") {
		t.Fatal("formatted key is not visibly redacted")
	}
}

func TestTailnetAllowlistPolicyNamesSelectTheSamePolicy(t *testing.T) {
	t.Parallel()
	for _, policy := range []TailnetExitPolicy{TailnetExitPolicyLuxorAllowlist, TailnetExitPolicyTenkiAllowlist} {
		got, err := tailnetExitPolicyProto(policy)
		if err != nil {
			t.Fatalf("%s: %v", policy, err)
		}
		if got != sandboxv1.TailnetExitPolicy_TAILNET_EXIT_POLICY_TENKI_ALLOWLIST {
			t.Fatalf("%s = %s", policy, got)
		}
	}
}

func TestTailnetDefaultsInheritWorkspacePolicies(t *testing.T) {
	t.Parallel()
	got, err := tailnetAttachmentProto(TailnetAttachment{AuthKey: NewTailnetAuthKey("tskey-auth-secret")})
	if err != nil {
		t.Fatalf("tailnet proto: %v", err)
	}
	if got.GetProvider() != "tailscale" {
		t.Fatalf("provider = %q", got.GetProvider())
	}
	if got.GetExitPolicy() != sandboxv1.TailnetExitPolicy_TAILNET_EXIT_POLICY_UNSPECIFIED {
		t.Fatalf("exit policy = %s", got.GetExitPolicy())
	}
	if got.GetEphemeralPausePolicy() != sandboxv1.TailnetEphemeralPausePolicy_TAILNET_EPHEMERAL_PAUSE_POLICY_UNSPECIFIED {
		t.Fatalf("ephemeral pause policy = %s", got.GetEphemeralPausePolicy())
	}
}

func TestTailnetRejectsUnsupportedProviderBeforeCredential(t *testing.T) {
	_, err := tailnetAttachmentProto(TailnetAttachment{Provider: "other"})
	if err == nil || !strings.Contains(err.Error(), "unsupported tailnet provider") {
		t.Fatalf("provider error = %v", err)
	}
}

func TestTailnetLegacyStatusDefaultsProvider(t *testing.T) {
	status := tailnetStatusFromProto(&sandboxv1.TailnetStatus{State: "joining"})
	if status.Provider != string(TailnetProviderTailscale) {
		t.Fatalf("legacy provider = %q", status.Provider)
	}
}

func TestTailnetStatusKeepsFutureProvider(t *testing.T) {
	status := tailnetStatusFromProto(&sandboxv1.TailnetStatus{Provider: "future", State: "online"})
	if status.Provider != "future" {
		t.Fatalf("provider = %q", status.Provider)
	}
}

func TestTailnetSavedProfileCredential(t *testing.T) {
	profile := "11111111-1111-4111-8111-111111111111"
	request, err := tailnetAttachmentProto(TailnetAttachment{ProfileID: profile, ProfileRevision: 3})
	if err != nil {
		t.Fatal(err)
	}
	if request.GetProfileId() != profile || request.GetProfileRevision() != 3 || request.GetAuthKey() != "" {
		t.Fatal("saved connection reference was not preserved")
	}
	_, err = tailnetAttachmentProto(TailnetAttachment{ProfileID: profile, AuthKey: NewTailnetAuthKey("tskey-auth-sentinel")})
	if err == nil {
		t.Fatal("mixed credentials must be rejected")
	}
}

func TestTypedTailnetExposureRequiresAcknowledgement(t *testing.T) {
	request, err := tailnetAttachmentProto(TailnetAttachment{AuthKey: NewTailnetAuthKey("tskey-auth-test"), ExposedPorts: []TailnetPort{{Port: 6081, Protocol: "udp"}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(request.GetExposePorts()) != 0 {
		t.Fatal("UDP also exposed legacy TCP")
	}
	if tailnetExposureAccepted(request, nil) {
		t.Fatal("old server accepted typed exposure")
	}
	tcp := &sandboxv1.TailnetStatus{ExposedPorts: []*sandboxv1.TailnetPort{{Port: 6081, Protocol: sandboxv1.TailnetPortProtocol_TAILNET_PORT_PROTOCOL_TCP}}}
	if tailnetExposureAccepted(request, tcp) {
		t.Fatal("TCP acknowledgement accepted for UDP")
	}
	if !tailnetExposureAccepted(request, &sandboxv1.TailnetStatus{ExposedPorts: request.GetExposedPorts()}) {
		t.Fatal("matching exposure rejected")
	}
}

func TestTailnetDNSPresence(t *testing.T) {
	for _, value := range []*bool{nil, proto.Bool(false), proto.Bool(true)} {
		request, err := tailnetAttachmentProto(TailnetAttachment{AuthKey: NewTailnetAuthKey("sentinel"), AcceptDNS: value})
		if err != nil {
			t.Fatal(err)
		}
		if value == nil {
			if request.AcceptDns != nil {
				t.Fatal("omitted DNS setting gained presence")
			}
			continue
		}
		if request.AcceptDns == nil || *request.AcceptDns != *value {
			t.Fatal("DNS setting lost presence or value")
		}
	}
}

func (h *tailnetCaptureHandler) TerminateSession(_ context.Context, req *connect.Request[sandboxv1.TerminateSessionRequest]) (*connect.Response[sandboxv1.TerminateSessionResponse], error) {
	h.terminated = req.Msg.GetSessionId()
	return connect.NewResponse(&sandboxv1.TerminateSessionResponse{}), nil
}

func TestTailnetOldAPIDNSRejectionCleansUp(t *testing.T) {
	handler := &tailnetCaptureHandler{}
	path, endpoint := sandboxv1connect.NewSandboxServiceHandler(handler)
	mux := http.NewServeMux()
	mux.Handle(path, endpoint)
	server := httptest.NewUnstartedServer(mux)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	defer server.Close()
	client, err := New(WithAuthToken("tk_test"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_, err = client.Create(t.Context(), WithTailnet(TailnetAttachment{AuthKey: NewTailnetAuthKey("sentinel"), AcceptDNS: proto.Bool(true)}))
	if err == nil || !strings.Contains(err.Error(), "did not acknowledge") {
		t.Fatalf("expected compatibility failure, got %v", err)
	}
	if handler.terminated != "session-1" {
		t.Fatal("unacknowledged allocation was not terminated")
	}
}
