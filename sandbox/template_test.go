package sandbox

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestCreateTemplate(t *testing.T) {
	t.Parallel()

	h := &controlHandler{}
	h.createTemplateFn = func(req *connect.Request[sandboxv1.CreateTemplateRequest]) (*connect.Response[sandboxv1.CreateTemplateResponse], error) {
		if req.Msg.GetWorkspaceId() != "" {
			t.Fatalf("unexpected workspace_id: %q", req.Msg.GetWorkspaceId())
		}
		if req.Msg.GetName() != "python" {
			t.Fatalf("unexpected name: %q", req.Msg.GetName())
		}
		if req.Msg.GetBaseImageId() != "sandbox" {
			t.Fatalf("unexpected base_image_id: %q", req.Msg.GetBaseImageId())
		}
		if req.Msg.GetSetupScript() != "uv sync" {
			t.Fatalf("unexpected setup_script: %q", req.Msg.GetSetupScript())
		}
		if req.Msg.GetStartCmd() != "uv run app" {
			t.Fatalf("unexpected start_cmd: %q", req.Msg.GetStartCmd())
		}
		if req.Msg.GetEnvVars()["FOO"] != "bar" {
			t.Fatalf("unexpected env_vars: %#v", req.Msg.GetEnvVars())
		}
		if req.Msg.GetResources().GetCpuCores() != 4 || req.Msg.GetResources().GetMemoryMb() != 8192 {
			t.Fatalf("unexpected resources: %#v", req.Msg.GetResources())
		}
		if req.Msg.GetParentImage() != "acme/base:prod" {
			t.Fatalf("unexpected parent_image: %q", req.Msg.GetParentImage())
		}
		return connect.NewResponse(&sandboxv1.CreateTemplateResponse{
			Template: &sandboxv1.Template{
				Id:             "tpl-001",
				WorkspaceId:    "ws-001",
				OwnerType:      "workspace",
				OwnerId:        "ws-001",
				Name:           "python",
				BaseImageId:    "sandbox",
				SetupScript:    "uv sync",
				StartCmd:       stringPtr("uv run app"),
				EnvVars:        map[string]string{"FOO": "bar"},
				Resources:      &sandboxv1.TemplateResources{CpuCores: 4, MemoryMb: 8192},
				DefinitionMode: sandboxv1.TemplateDefinitionMode_TEMPLATE_DEFINITION_MODE_LEGACY,
				CreatedAt:      timestamppb.New(time.Unix(1, 0)),
				UpdatedAt:      timestamppb.New(time.Unix(2, 0)),
			},
		}), nil
	}

	client := newControlTestClient(t, h)
	template, err := client.CreateTemplate(context.Background(),
		WithTemplateName("python"),
		WithBaseImageID("sandbox"),
		WithSetupScript("uv sync"),
		WithStartCmd("uv run app"),
		WithEnvs(map[string]string{"FOO": "bar"}),
		WithTemplateResources(4, 8192),
		WithParentImage("acme/base:prod"),
	)
	if err != nil {
		t.Fatalf("CreateTemplate: %v", err)
	}
	if template.ID != "tpl-001" || template.Resources == nil || template.Resources.CPUCores != 4 {
		t.Fatalf("unexpected template: %#v", template)
	}
	if template.DefinitionMode != TemplateDefinitionModeLegacy {
		t.Fatalf("unexpected definition mode: %q", template.DefinitionMode)
	}
}

func TestTemplateCRUDAndBuild(t *testing.T) {
	t.Parallel()

	h := &controlHandler{}
	h.getTemplateFn = func(req *connect.Request[sandboxv1.GetTemplateRequest]) (*connect.Response[sandboxv1.GetTemplateResponse], error) {
		if req.Msg.GetTemplateId() != "tpl-001" {
			t.Fatalf("unexpected template_id: %q", req.Msg.GetTemplateId())
		}
		return connect.NewResponse(&sandboxv1.GetTemplateResponse{
			Template: &sandboxv1.Template{Id: "tpl-001", WorkspaceId: "ws-001", OwnerType: "workspace", OwnerId: "ws-001", Name: "alpha"},
		}), nil
	}
	h.listTemplatesFn = func(req *connect.Request[sandboxv1.ListTemplatesRequest]) (*connect.Response[sandboxv1.ListTemplatesResponse], error) {
		if req.Msg.GetWorkspaceId() != "" {
			t.Fatalf("unexpected workspace_id: %q", req.Msg.GetWorkspaceId())
		}
		return connect.NewResponse(&sandboxv1.ListTemplatesResponse{
			Templates: []*sandboxv1.Template{
				{Id: "tpl-001", WorkspaceId: "ws-001", OwnerType: "workspace", OwnerId: "ws-001", Name: "alpha"},
				{Id: "tpl-002", WorkspaceId: "ws-001", OwnerType: "workspace", OwnerId: "ws-001", Name: "beta"},
			},
		}), nil
	}
	h.updateTemplateFn = func(req *connect.Request[sandboxv1.UpdateTemplateRequest]) (*connect.Response[sandboxv1.UpdateTemplateResponse], error) {
		if req.Msg.GetTemplateId() != "tpl-001" {
			t.Fatalf("unexpected template_id: %q", req.Msg.GetTemplateId())
		}
		if req.Msg.GetSetupScript() != "uv sync --frozen" {
			t.Fatalf("unexpected setup_script: %q", req.Msg.GetSetupScript())
		}
		if req.Msg.GetEnvVars()["FOO"] != "baz" {
			t.Fatalf("unexpected env_vars: %#v", req.Msg.GetEnvVars())
		}
		return connect.NewResponse(&sandboxv1.UpdateTemplateResponse{
			Template: &sandboxv1.Template{Id: "tpl-001", WorkspaceId: "ws-001", OwnerType: "workspace", OwnerId: "ws-001", Name: "alpha", SetupScript: "uv sync --frozen"},
		}), nil
	}
	h.deleteTemplateFn = func(req *connect.Request[sandboxv1.DeleteTemplateRequest]) (*connect.Response[sandboxv1.DeleteTemplateResponse], error) {
		if req.Msg.GetTemplateId() != "tpl-001" {
			t.Fatalf("unexpected template_id: %q", req.Msg.GetTemplateId())
		}
		return connect.NewResponse(&sandboxv1.DeleteTemplateResponse{
			Template: &sandboxv1.Template{Id: "tpl-001", WorkspaceId: "ws-001", OwnerType: "workspace", OwnerId: "ws-001", Name: "alpha"},
		}), nil
	}
	h.buildTemplateFn = func(req *connect.Request[sandboxv1.BuildTemplateRequest]) (*connect.Response[sandboxv1.BuildTemplateResponse], error) {
		if req.Msg.GetTemplateId() != "tpl-001" {
			t.Fatalf("unexpected template_id: %q", req.Msg.GetTemplateId())
		}
		if !reflect.DeepEqual(req.Msg.GetBuildSecrets(), map[string]string{"GIT_TOKEN": "token", "NPM_TOKEN": "npm"}) {
			t.Fatalf("unexpected build_secrets: %#v", req.Msg.GetBuildSecrets())
		}
		return connect.NewResponse(&sandboxv1.BuildTemplateResponse{
			Build: &sandboxv1.TemplateBuild{
				Id:         "build-001",
				TemplateId: "tpl-001",
				State:      sandboxv1.TemplateBuildState_TEMPLATE_BUILD_STATE_PENDING,
				Version:    1,
				StartedAt:  timestamppb.Now(),
			},
		}), nil
	}
	h.getTemplateBuildFn = func(req *connect.Request[sandboxv1.GetTemplateBuildRequest]) (*connect.Response[sandboxv1.GetTemplateBuildResponse], error) {
		if req.Msg.GetBuildId() != "build-001" {
			t.Fatalf("unexpected build_id: %q", req.Msg.GetBuildId())
		}
		return connect.NewResponse(&sandboxv1.GetTemplateBuildResponse{
			Build: &sandboxv1.TemplateBuild{
				Id:         "build-001",
				TemplateId: "tpl-001",
				State:      sandboxv1.TemplateBuildState_TEMPLATE_BUILD_STATE_BUILDING,
				Version:    1,
				StartedAt:  timestamppb.Now(),
			},
		}), nil
	}

	client := newControlTestClient(t, h)

	template, err := client.GetTemplate(context.Background(), "tpl-001")
	if err != nil || template.Name != "alpha" {
		t.Fatalf("GetTemplate: template=%#v err=%v", template, err)
	}

	templates, err := client.ListTemplates(context.Background())
	if err != nil || len(templates) != 2 {
		t.Fatalf("ListTemplates: templates=%d err=%v", len(templates), err)
	}

	template, err = client.UpdateTemplate(context.Background(), "tpl-001",
		WithSetupScript("uv sync --frozen"),
		WithEnvs(map[string]string{"FOO": "baz"}),
	)
	if err != nil || template.SetupScript != "uv sync --frozen" {
		t.Fatalf("UpdateTemplate: template=%#v err=%v", template, err)
	}

	secrets := map[string]string{"GIT_TOKEN": "token", "NPM_TOKEN": "npm"}
	secretsOption := WithBuildSecrets(secrets)
	secrets["GIT_TOKEN"] = "mutated"
	build, err := client.BuildTemplate(context.Background(), "tpl-001", secretsOption)
	if err != nil || build.State != TemplateBuildStatePending {
		t.Fatalf("BuildTemplate: build=%#v err=%v", build, err)
	}

	build, err = client.GetTemplateBuild(context.Background(), "build-001")
	if err != nil || build.State != TemplateBuildStateBuilding {
		t.Fatalf("GetTemplateBuild: build=%#v err=%v", build, err)
	}

	template, err = client.DeleteTemplate(context.Background(), "tpl-001")
	if err != nil || template.ID != "tpl-001" {
		t.Fatalf("DeleteTemplate: template=%#v err=%v", template, err)
	}
}

func TestTemplateBuildFromProtoPreservesBuildSecretKeys(t *testing.T) {
	t.Parallel()

	protoBuild := &sandboxv1.TemplateBuild{Provenance: &sandboxv1.TemplateBuildProvenance{
		BuildSecretKeys: []string{"GIT_TOKEN", "NPM_TOKEN"},
	}}
	build := templateBuildFromProto(protoBuild)
	protoBuild.Provenance.BuildSecretKeys[0] = "mutated"

	if build == nil || build.Provenance == nil || !reflect.DeepEqual(build.Provenance.BuildSecretKeys, []string{"GIT_TOKEN", "NPM_TOKEN"}) {
		t.Fatalf("unexpected provenance: %#v", build)
	}
}

func TestTemplateBuildFromProtoCarriesUsers(t *testing.T) {
	t.Parallel()

	defaultUser := "user"
	build := templateBuildFromProto(&sandboxv1.TemplateBuild{
		Provenance: &sandboxv1.TemplateBuildProvenance{DefaultUser: &defaultUser},
		Failure: &sandboxv1.TemplateBuildFailure{
			Code: "BUILD_STEP_FAILED", Step: &sandboxv1.TemplateBuildStepReference{Kind: "run", Label: "Step 1", User: "root"},
		},
	})
	if build.Provenance.DefaultUser != "user" || build.Failure.Step.User != "root" {
		t.Fatalf("users = %q, %q", build.Provenance.DefaultUser, build.Failure.Step.User)
	}
	if plain := templateBuildFromProto(&sandboxv1.TemplateBuild{Provenance: &sandboxv1.TemplateBuildProvenance{}}); plain.Provenance.DefaultUser != "" {
		t.Fatalf("a build without a default user reports %q", plain.Provenance.DefaultUser)
	}
}

func TestWaitForTemplateBuild(t *testing.T) {
	t.Parallel()

	orig := templateBuildPollInterval
	templateBuildPollInterval = 5 * time.Millisecond
	t.Cleanup(func() { templateBuildPollInterval = orig })

	state := sandboxv1.TemplateBuildState_TEMPLATE_BUILD_STATE_BUILDING
	h := &controlHandler{}
	h.getTemplateBuildFn = func(_ *connect.Request[sandboxv1.GetTemplateBuildRequest]) (*connect.Response[sandboxv1.GetTemplateBuildResponse], error) {
		resp := &sandboxv1.GetTemplateBuildResponse{
			Build: &sandboxv1.TemplateBuild{
				Id:         "build-001",
				TemplateId: "tpl-001",
				State:      state,
				Version:    1,
				StartedAt:  timestamppb.Now(),
			},
		}
		state = sandboxv1.TemplateBuildState_TEMPLATE_BUILD_STATE_READY
		return connect.NewResponse(resp), nil
	}

	client := newControlTestClient(t, h)
	build, err := client.WaitForTemplateBuild(context.Background(), "build-001")
	if err != nil {
		t.Fatalf("WaitForTemplateBuild: %v", err)
	}
	if build.State != TemplateBuildStateReady {
		t.Fatalf("unexpected state: %q", build.State)
	}
}

func TestWaitForTemplateBuildFailed(t *testing.T) {
	t.Parallel()

	h := &controlHandler{}
	h.getTemplateBuildFn = func(_ *connect.Request[sandboxv1.GetTemplateBuildRequest]) (*connect.Response[sandboxv1.GetTemplateBuildResponse], error) {
		return connect.NewResponse(&sandboxv1.GetTemplateBuildResponse{
			Build: &sandboxv1.TemplateBuild{
				Id:           "build-001",
				TemplateId:   "tpl-001",
				State:        sandboxv1.TemplateBuildState_TEMPLATE_BUILD_STATE_FAILED,
				Version:      1,
				Error:        stringPtr("pip install failed"),
				BuildLogTail: stringPtr("last lines"),
				StartedAt:    timestamppb.Now(),
			},
		}), nil
	}

	client := newControlTestClient(t, h)
	build, err := client.WaitForTemplateBuild(context.Background(), "build-001")
	if !errors.Is(err, ErrTemplateBuildFailed) {
		t.Fatalf("expected ErrTemplateBuildFailed, got %v", err)
	}
	if build == nil || build.Error != "pip install failed" {
		t.Fatalf("unexpected build: %#v", build)
	}
}

func TestWaitForTemplateBuildWithEventsPreservesOrderAndDeduplicates(t *testing.T) {
	orig := templateBuildPollInterval
	templateBuildPollInterval = 5 * time.Millisecond
	t.Cleanup(func() { templateBuildPollInterval = orig })

	progress := &sandboxv1.TemplateBuildEvent{Event: &sandboxv1.TemplateBuildEvent_Progress{Progress: &sandboxv1.TemplateBuildProgressEvent{
		Timestamp: timestamppb.Now(), Phase: "build", State: sandboxv1.TemplateBuildProgressState_TEMPLATE_BUILD_PROGRESS_STATE_STARTED,
	}}}
	logEvent := &sandboxv1.TemplateBuildEvent{Event: &sandboxv1.TemplateBuildEvent_Log{Log: &sandboxv1.TemplateBuildLogEvent{
		Timestamp: timestamppb.Now(), Phase: "build", Stream: sandboxv1.TemplateBuildLogStream_TEMPLATE_BUILD_LOG_STREAM_STDOUT, Data: "ok\n",
	}}}
	calls := 0
	h := &controlHandler{}
	h.getTemplateBuildFn = func(_ *connect.Request[sandboxv1.GetTemplateBuildRequest]) (*connect.Response[sandboxv1.GetTemplateBuildResponse], error) {
		calls++
		state := sandboxv1.TemplateBuildState_TEMPLATE_BUILD_STATE_BUILDING
		events := []*sandboxv1.TemplateBuildEvent{progress}
		if calls > 1 {
			state = sandboxv1.TemplateBuildState_TEMPLATE_BUILD_STATE_READY
			events = append(events, logEvent)
		}
		return connect.NewResponse(&sandboxv1.GetTemplateBuildResponse{Build: &sandboxv1.TemplateBuild{
			Id: "build-001", TemplateId: "tpl-001", State: state, Version: 1, Events: events,
		}}), nil
	}

	var observed []string
	client := newControlTestClient(t, h)
	_, err := client.WaitForTemplateBuildWithEvents(context.Background(), "build-001", func(event TemplateBuildEvent) error {
		if event.Progress != nil {
			observed = append(observed, event.Progress.State)
		} else {
			observed = append(observed, event.Log.Data)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WaitForTemplateBuildWithEvents: %v", err)
	}
	if !reflect.DeepEqual(observed, []string{"started", "ok\n"}) {
		t.Fatalf("unexpected events: %#v", observed)
	}
}

func TestCreateWithImageOption(t *testing.T) {
	t.Parallel()

	h := &controlHandler{}
	h.createSessionFn = func(req *connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
		if req.Msg.GetRegistryRef() != "pub/template:prod" {
			t.Fatalf("unexpected registry_ref: %q", req.Msg.GetRegistryRef())
		}
		if req.Msg.GetSnapshotId() != "" {
			t.Fatalf("expected snapshot_id to be cleared, got %q", req.Msg.GetSnapshotId())
		}
		if req.Msg.CpuCores != nil {
			t.Fatalf("expected cpu_cores to be omitted for template inheritance, got %v", req.Msg.CpuCores)
		}
		if req.Msg.MemoryMb != nil {
			t.Fatalf("expected memory_mb to be omitted for template inheritance, got %v", req.Msg.MemoryMb)
		}
		return connect.NewResponse(&sandboxv1.CreateSessionResponse{
			Session: &sandboxv1.SandboxSession{
				Id:        "session-1",
				State:     sandboxv1.SessionState_SESSION_STATE_RUNNING,
				OwnerType: defaultCreateOwnerType,
				OwnerId:   defaultCreateOwnerID,
			},
		}), nil
	}

	client := newControlTestClient(t, h)
	session, err := client.Create(context.Background(), WithWorkspaceID("ws-1"), WithImage("pub/template:prod"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if session.ID != "session-1" {
		t.Fatalf("unexpected session id: %q", session.ID)
	}
}

func TestCreateFromTemplateSpec(t *testing.T) {
	t.Parallel()

	templateID := "8d995c1c-8e24-4b3a-a8ab-a00316357385"
	h := &controlHandler{}
	h.createSessionFn = func(req *connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
		if req.Msg.GetTemplateSpecId() != templateID {
			t.Fatalf("unexpected template_spec_id: %q", req.Msg.GetTemplateSpecId())
		}
		if !reflect.DeepEqual(req.Msg.GetSetupEnv(), map[string]string{"MODE": "dev"}) {
			t.Fatalf("unexpected setup_env: %#v", req.Msg.GetSetupEnv())
		}
		if !reflect.DeepEqual(req.Msg.GetSetupSecrets(), map[string]string{"GH_TOKEN": "secret"}) {
			t.Fatalf("unexpected setup_secrets: %#v", req.Msg.GetSetupSecrets())
		}
		if req.Msg.CpuCores != nil || req.Msg.MemoryMb != nil || req.Msg.DiskSizeGb != nil {
			t.Fatal("expected default resources to be omitted for template spec")
		}
		return connect.NewResponse(&sandboxv1.CreateSessionResponse{Session: &sandboxv1.SandboxSession{
			Id: "session-template-spec", State: sandboxv1.SessionState_SESSION_STATE_RUNNING,
			OwnerType: defaultCreateOwnerType, OwnerId: defaultCreateOwnerID,
		}}), nil
	}

	client := newControlTestClient(t, h)
	_, err := client.Create(context.Background(),
		WithWorkspaceID("ws-1"),
		FromTemplateSpec(&Template{ID: templateID}),
		WithSetupEnvs(map[string]string{"MODE": "dev"}),
		WithSetupSecrets(map[string]string{"GH_TOKEN": "secret"}),
	)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
}

func TestCreateRejectsConflictingTemplateSpecSource(t *testing.T) {
	t.Parallel()

	client := newControlTestClient(t, &controlHandler{})
	_, err := client.Create(context.Background(),
		WithWorkspaceID("ws-1"),
		WithImage("acme/app:latest"),
		FromTemplateSpec("8d995c1c-8e24-4b3a-a8ab-a00316357385"),
	)
	if err == nil || !strings.Contains(err.Error(), "only one of image, container image, snapshot, or template spec") {
		t.Fatalf("expected source conflict, got %v", err)
	}
}

func TestTemplateSpecCreateUsesLongDefaultWaitTimeout(t *testing.T) {
	t.Parallel()

	cfg := defaultCreateConfig(nil)
	FromTemplateSpec("8d995c1c-8e24-4b3a-a8ab-a00316357385").applyCreate(&cfg)
	if got := effectiveCreateWaitTimeout(cfg); got != DefaultTemplateSpecCreateTimeout {
		t.Fatalf("effectiveCreateWaitTimeout() = %s, want %s", got, DefaultTemplateSpecCreateTimeout)
	}
	WithWaitTimeout(time.Minute).applyCreate(&cfg)
	if got := effectiveCreateWaitTimeout(cfg); got != time.Minute {
		t.Fatalf("explicit effectiveCreateWaitTimeout() = %s, want 1m", got)
	}
}

func TestCreateWithSnapshotOmitsDefaultResourceOverrides(t *testing.T) {
	t.Parallel()

	h := &controlHandler{}
	h.createSessionFn = func(req *connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
		if req.Msg.GetSnapshotId() != "snap-001" {
			t.Fatalf("unexpected snapshot_id: %q", req.Msg.GetSnapshotId())
		}
		if req.Msg.CpuCores != nil {
			t.Fatalf("expected cpu_cores to be omitted for snapshot restore, got %v", req.Msg.CpuCores)
		}
		if req.Msg.MemoryMb != nil {
			t.Fatalf("expected memory_mb to be omitted for snapshot restore, got %v", req.Msg.MemoryMb)
		}
		if req.Msg.DiskSizeGb != nil {
			t.Fatalf("expected disk_size_gb to be omitted for snapshot restore, got %v", req.Msg.DiskSizeGb)
		}
		return connect.NewResponse(&sandboxv1.CreateSessionResponse{
			Session: &sandboxv1.SandboxSession{
				Id:        "session-snapshot",
				State:     sandboxv1.SessionState_SESSION_STATE_RUNNING,
				OwnerType: defaultCreateOwnerType,
				OwnerId:   defaultCreateOwnerID,
			},
		}), nil
	}

	client := newControlTestClient(t, h)
	session, err := client.Create(context.Background(), WithWorkspaceID("ws-1"), WithSnapshot("snap-001"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if session.ID != "session-snapshot" {
		t.Fatalf("unexpected session id: %q", session.ID)
	}
}

func TestCreateWithImageExplicitResources(t *testing.T) {
	t.Parallel()

	h := &controlHandler{}
	h.createSessionFn = func(req *connect.Request[sandboxv1.CreateSessionRequest]) (*connect.Response[sandboxv1.CreateSessionResponse], error) {
		if req.Msg.CpuCores == nil || *req.Msg.CpuCores != 4 {
			t.Fatalf("expected cpu_cores override 4, got %v", req.Msg.CpuCores)
		}
		if req.Msg.MemoryMb == nil || *req.Msg.MemoryMb != 8192 {
			t.Fatalf("expected memory_mb override 8192, got %v", req.Msg.MemoryMb)
		}
		return connect.NewResponse(&sandboxv1.CreateSessionResponse{
			Session: &sandboxv1.SandboxSession{
				Id:        "session-2",
				State:     sandboxv1.SessionState_SESSION_STATE_RUNNING,
				OwnerType: defaultCreateOwnerType,
				OwnerId:   defaultCreateOwnerID,
			},
		}), nil
	}

	client := newControlTestClient(t, h)
	session, err := client.Create(
		context.Background(),
		WithWorkspaceID("ws-1"),
		WithImage("pub/template:prod"),
		WithCPUCores(4),
		WithMemoryMB(8192),
	)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if session.ID != "session-2" {
		t.Fatalf("unexpected session id: %q", session.ID)
	}
}

func TestRegistryLookupsSendWorkspaceID(t *testing.T) {
	t.Parallel()

	workspaceID := "01900000-0000-7000-8000-0000000000aa"
	h := &controlHandler{}
	h.getRegistryImageFn = func(req *connect.Request[sandboxv1.GetRegistryImageRequest]) (*connect.Response[sandboxv1.GetRegistryImageResponse], error) {
		if req.Msg.GetRef() != "base:prod" || req.Msg.GetWorkspaceId() != workspaceID {
			t.Fatalf("unexpected get request: %v", req.Msg)
		}
		return connect.NewResponse(&sandboxv1.GetRegistryImageResponse{Detail: &sandboxv1.RegistryImageDetail{
			Image: &sandboxv1.RegistryImage{
				Id:            "01900000-0000-7000-8000-0000000000bb",
				WorkspaceId:   &workspaceID,
				Name:          "base",
				Kind:          sandboxv1.RegistryImageKind_REGISTRY_IMAGE_KIND_TEMPLATE,
				Visibility:    sandboxv1.RegistryVisibility_REGISTRY_VISIBILITY_PRIVATE,
				WorkspaceSlug: "acme",
			},
		}}), nil
	}
	h.resolveRegistryRefFn = func(req *connect.Request[sandboxv1.ResolveRegistryRefRequest]) (*connect.Response[sandboxv1.ResolveRegistryRefResponse], error) {
		if req.Msg.GetRef() != "base:prod" || req.Msg.GetWorkspaceId() != workspaceID {
			t.Fatalf("unexpected resolve request: %v", req.Msg)
		}
		return connect.NewResponse(&sandboxv1.ResolveRegistryRefResponse{Resolved: &sandboxv1.ResolvedRegistryRef{
			ImageId:             "01900000-0000-7000-8000-0000000000bb",
			OwningWorkspaceId:   &workspaceID,
			OwningWorkspaceSlug: "acme",
			ImageName:           "base",
			Kind:                sandboxv1.RegistryImageKind_REGISTRY_IMAGE_KIND_TEMPLATE,
			Visibility:          sandboxv1.RegistryVisibility_REGISTRY_VISIBILITY_PRIVATE,
		}}), nil
	}

	client := newControlTestClient(t, h)
	option := WithRegistryLookupWorkspaceID(workspaceID)
	if _, err := client.GetRegistryImage(context.Background(), "base:prod", option); err != nil {
		t.Fatalf("GetRegistryImage: %v", err)
	}
	if _, err := client.ResolveRegistryRef(context.Background(), "base:prod", option); err != nil {
		t.Fatalf("ResolveRegistryRef: %v", err)
	}
}

func stringPtr(s string) *string {
	return &s
}

func TestTemplateSpecUser(t *testing.T) {
	spec := NewTemplateSpec().
		Run("useradd -m -u 1002 user", RunStepOptions{User: "root"}).
		RunArgs([]string{"make"}).
		User("user")
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	got := mustSpecProto(t, spec)
	if got.User != "user" {
		t.Fatalf("user = %q", got.User)
	}
	if got.Steps[0].GetRun().GetUser() != "root" || got.Steps[1].GetRun().GetUser() != "" {
		t.Fatalf("step users = %q, %q", got.Steps[0].GetRun().GetUser(), got.Steps[1].GetRun().GetUser())
	}

	parsed := specFromAuthoredJSON(t, `{"specVersion":"luxor.template.v1","base":{"image":"sandbox"},"user":"1000",`+
		`"steps":[{"run":{"command":"id","user":"root"}}]}`)
	if parsed.User != "1000" || parsed.Steps[0].GetRun().GetUser() != "root" {
		t.Fatalf("parsed users = %q, %q", parsed.User, parsed.Steps[0].GetRun().GetUser())
	}
	if NewTemplateSpec().toProto().User != "" {
		t.Fatal("a spec without User keeps the image's account")
	}
}

func TestTemplateSpecUserValidation(t *testing.T) {
	spec := NewTemplateSpec().
		Run("id", RunStepOptions{User: "user"}).
		User("Bad User")
	var validationErr *TemplateSpecValidationError
	if err := spec.Validate(); !errors.As(err, &validationErr) {
		t.Fatalf("expected validation error, got %v", err)
	}
	want := map[string]bool{"user": false, "steps[0].run.user": false}
	for _, violation := range validationErr.Violations {
		if _, ok := want[violation.Field]; ok {
			want[violation.Field] = true
		}
	}
	for field, found := range want {
		if !found {
			t.Fatalf("missing violation for %q in %v", field, validationErr.Violations)
		}
	}
	for _, user := range []string{"user", "_svc", "1000", "a-b_c"} {
		if err := NewTemplateSpec().User(user).Validate(); err != nil {
			t.Fatalf("User(%q): %v", user, err)
		}
	}
	if err := NewTemplateSpec().User("x23456789012345678901234567890123").Validate(); err == nil {
		t.Fatal("a 33-character user must be refused")
	}
	for _, user := range []string{" ", " user ", "007", "2147483648"} {
		if err := NewTemplateSpec().User(user).Validate(); err == nil {
			t.Fatalf("User(%q) must be refused", user)
		}
	}
	if err := NewTemplateSpec().User("2147483647").Validate(); err != nil {
		t.Fatalf("the largest uid is valid: %v", err)
	}
}

func Test_TemplateSpec_validateForSubmission(t *testing.T) {
	t.Parallel()
	spec := NewTemplateSpec().FromDockerfile("FROM alpine\nCOPY app /app\n")
	data, err := spec.ToJSON()
	require.NoError(t, err)
	imported, err := TemplateSpecFromJSON(data)
	require.NoError(t, err)
	for _, tt := range []struct {
		name    string
		spec    TemplateSpec
		wantErr error
	}{
		{"When_the_spec_is_invalid_then_should_reject_it", spec.User("bad user"), ErrTemplateSpecInvalid},
		{"When_local_context_is_set_then_should_accept_it", spec, nil},
		{"When_an_archive_is_attached_then_should_accept_it", imported.WithUploadedContext(strings.Repeat("a", 64)), nil},
		{"When_copy_has_no_context_then_should_require_one", imported, ErrTemplateSpecInvalid},
		{"When_the_Dockerfile_reads_no_files_then_should_accept_it", NewTemplateSpec().FromDockerfile("FROM alpine\nRUN true\n"), nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, tt.spec.validateForSubmission(), tt.wantErr)
		})
	}
}

func Test_Client_DockerfileContextAfterImport(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"COPY", "ADD"} {
		t.Run("When_"+op+"_loses_its_local_directory_then_should_require_context_before_submission", func(t *testing.T) {
			t.Parallel()
			dir := writeContextFiles(t, map[string]string{"app": "hello"})
			spec := NewTemplateSpec().FromDockerfile("FROM alpine\n"+op+" app /app\n", DockerfileOptions{Context: dir})
			data, err := spec.ToJSON()
			require.NoError(t, err)
			assert.NotContains(t, string(data), dir)
			restored, err := TemplateSpecFromJSON(data)
			require.NoError(t, err)
			require.NoError(t, restored.Validate())
			h := &contextUploadHandler{stored: map[string][]byte{}}
			client := newControlTestClient(t, h)
			created, err := client.CreateTemplate(t.Context(), WithTemplateName("app"), WithTemplateSpec(restored))
			require.ErrorIs(t, err, ErrTemplateSpecInvalid)
			require.ErrorContains(t, err, "WithLocalContext")
			assert.Nil(t, created)
			updated, err := client.UpdateTemplate(t.Context(), "tpl-1", WithTemplateSpec(restored))
			require.ErrorIs(t, err, ErrTemplateSpecInvalid)
			require.ErrorContains(t, err, "WithUploadedContext")
			assert.Nil(t, updated)
			assert.Empty(t, h.lookups)
			assert.Empty(t, h.created)
			_, err = client.CreateTemplate(t.Context(), WithTemplateName("app"), WithTemplateSpec(restored.WithLocalContext(LocalContext{Dir: dir})))
			require.NoError(t, err)
			require.Len(t, h.created, 1)
			digest := h.created[0].GetBuilderSpec().GetContext().GetSource().GetUpload().GetSha256()
			assert.Contains(t, h.stored, digest)
			require.Len(t, h.begun, 1)
		})
	}
}

func Test_Client_UpdateTemplate(t *testing.T) {
	dir := writeContextFiles(t, map[string]string{"app/index.js": "1"})
	spec := NewTemplateSpec().FromContainerImage("node:22").Copy("app", "/app").WithLocalContext(LocalContext{Dir: dir})
	want := &Template{ID: "tpl-1", WorkspaceID: "ws-9", EnvVars: map[string]string{}, Warnings: []SandboxWarning{},
		Visibility: TemplateVisibilityUnspecified, DefinitionMode: TemplateDefinitionModeUnspecified}
	for _, tt := range []struct {
		name       string
		option     TemplateOption
		getErr     error
		wantErr    error
		want       *Template
		workspaces []string
	}{
		{name: "When_lookup_is_denied_then_should_stop_before_upload", option: WithWorkspaceID("ws-2"),
			getErr: connect.NewError(connect.CodePermissionDenied, errors.New("denied")), wantErr: ErrPermissionDenied},
		{name: "When_workspace_is_omitted_then_should_upload_to_template_workspace", want: want, workspaces: []string{"ws-9"}},
		{name: "When_workspace_differs_then_should_upload_to_template_workspace", option: WithWorkspaceID("ws-2"), want: want, workspaces: []string{"ws-9"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := &contextUploadHandler{stored: map[string][]byte{}}
			h.getTemplateFn = func(req *connect.Request[sandboxv1.GetTemplateRequest]) (*connect.Response[sandboxv1.GetTemplateResponse], error) {
				assert.Equal(t, want.ID, req.Msg.TemplateId)
				if tt.getErr != nil {
					return nil, tt.getErr
				}
				return connect.NewResponse(&sandboxv1.GetTemplateResponse{Template: &sandboxv1.Template{Id: want.ID, WorkspaceId: want.WorkspaceID}}), nil
			}
			h.updateTemplateFn = func(req *connect.Request[sandboxv1.UpdateTemplateRequest]) (*connect.Response[sandboxv1.UpdateTemplateResponse], error) {
				assert.Contains(t, h.stored, req.Msg.GetBuilderSpec().GetContext().GetSource().GetUpload().GetSha256())
				return connect.NewResponse(&sandboxv1.UpdateTemplateResponse{Template: &sandboxv1.Template{Id: req.Msg.TemplateId, WorkspaceId: want.WorkspaceID}}), nil
			}
			client := newControlTestClient(t, h)
			got, err := client.UpdateTemplate(t.Context(), want.ID, WithTemplateSpec(spec), tt.option)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.workspaces, h.lookups)
		})
	}
}
