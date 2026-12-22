package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
	"go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1/sandboxv1connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"
)

func mustSpecProto(t *testing.T, spec TemplateSpec) *sandboxv1.TemplateBuildSpec {
	t.Helper()
	data, err := spec.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON: %v", err)
	}
	parsed, err := TemplateSpecFromJSON(data)
	if err != nil {
		t.Fatalf("TemplateSpecFromJSON: %v", err)
	}
	return parsed.toProto()
}

func specFromAuthoredJSON(t *testing.T, authored string) *sandboxv1.TemplateBuildSpec {
	t.Helper()
	return mustTemplateSpecFromJSON(t, authored).toProto()
}

func mustTemplateSpecFromJSON(t *testing.T, authored string) TemplateSpec {
	t.Helper()
	spec, err := TemplateSpecFromJSON([]byte(authored))
	if err != nil {
		t.Fatalf("unmarshal authored JSON: %v", err)
	}
	return spec
}

func Test_NewTemplateSpec(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want *sandboxv1.TemplateBuildSpec
	}{
		{name: "When_nothing_is_set_then_should_leave_the_spec_version_and_base_to_the_server", want: &sandboxv1.TemplateBuildSpec{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := mustSpecProto(t, NewTemplateSpec())

			if !proto.Equal(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

// The canonical filesystem example from the template build spec. The builder
// must serialize equivalently to the shared cross-SDK contract.
func TestTemplateSpecFilesystemCanonicalExample(t *testing.T) {
	spec := NewTemplateSpec().
		FromBaseImage(BaseImageV1).
		Workdir("/home/tenki/app").
		WithGitContext(GitContext{
			Repo:         "https://github.com/acme/app",
			Ref:          "main",
			CheckoutDest: "/home/tenki/app",
			CheckoutMode: CheckoutModeContents,
			Ignore:       []string{".git/cache"},
		}).
		BuildEnv(map[string]string{"NODE_ENV": "production"}).
		Run("npm ci", RunStepOptions{Timeout: 1800 * time.Second}).
		Copy("ops/nginx.conf", "/etc/nginx/nginx.conf").
		WriteFile("/home/tenki/app/.template-built", "ready\n").
		RuntimeEnv(map[string]string{"PORT": "3000"}).
		Start("npm run dev", StartOptions{RunAt: RunAtBuild, Workdir: "/home/tenki/app"}).
		SnapshotMode(SnapshotModeFilesystem).
		ReadyWhen(ReadyWhen{
			Timeout:      60 * time.Second,
			PollInterval: time.Second,
			Checks:       []ReadyCheck{ReadyHTTP("http://127.0.0.1:3000/health", 200, 204)},
		}).
		StopGrace(30 * time.Second).
		Resources(TemplateResources{CPUCores: 2, MemoryMB: 4096, DiskSizeGB: 10})

	want := specFromAuthoredJSON(t, `{
		"base": {"baseImageVersion": "v1"},
		"workdir": "/home/tenki/app",
		"context": {
			"source": {"git": {"repo": "https://github.com/acme/app", "ref": "main"}},
			"checkout": {"dest": "/home/tenki/app", "mode": "contents"},
			"ignore": [".git/cache"]
		},
		"build": {"env": {"NODE_ENV": "production"}},
		"steps": [
			{"run": {"command": "npm ci", "timeoutSeconds": 1800}},
			{"copy": {"src": "ops/nginx.conf", "dest": "/etc/nginx/nginx.conf"}},
			{"writeFile": {"path": "/home/tenki/app/.template-built", "content": "cmVhZHkK"}}
		],
		"runtime": {
			"env": {"PORT": "3000"},
			"runAt": "build",
			"start": {"command": "npm run dev", "workdir": "/home/tenki/app"},
			"snapshotMode": "filesystem",
			"readyWhen": {
				"timeoutSeconds": 60,
				"pollIntervalSeconds": 1,
				"checks": [{"http": {"url": "http://127.0.0.1:3000/health", "successStatusCodes": [200, 204]}}]
			},
			"stopGraceSeconds": 30
		},
		"resources": {"cpuCores": 2, "memoryMb": 4096, "diskSizeGb": 10}
	}`)

	got := mustSpecProto(t, spec)
	if !proto.Equal(want, got) {
		t.Fatalf("spec mismatch:\nwant: %s\ngot:  %s", protojson.Format(want), protojson.Format(got))
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

// The canonical memory template runtime example, including all three readiness
// check kinds and cold-fallback-relevant snapshot mode.
func TestTemplateSpecMemoryCanonicalExample(t *testing.T) {
	spec := NewTemplateSpec().
		FromBaseImage(BaseImageV1).
		Workdir("/home/tenki/app").
		StartArgs([]string{"npm", "run", "dev"}, StartOptions{RunAt: RunAtBuild, Workdir: "/home/tenki/app"}).
		SnapshotMode(SnapshotModeMemory).
		ReadyWhen(ReadyWhen{
			Timeout:      60 * time.Second,
			PollInterval: time.Second,
			Checks: []ReadyCheck{
				ReadyPort(3000),
				ReadyHTTP("http://127.0.0.1:3000/health"),
				ReadyExec("test -f /home/tenki/app/.ready", ExecCheckOptions{Timeout: 5 * time.Second}),
			},
		})

	want := specFromAuthoredJSON(t, `{
		"base": {"baseImageVersion": "v1"},
		"workdir": "/home/tenki/app",
		"runtime": {
			"runAt": "build",
			"start": {"argv": ["npm", "run", "dev"], "workdir": "/home/tenki/app"},
			"snapshotMode": "memory",
			"readyWhen": {
				"timeoutSeconds": 60,
				"pollIntervalSeconds": 1,
				"checks": [
					{"port": 3000},
					{"http": {"url": "http://127.0.0.1:3000/health"}},
					{"exec": {"command": "test -f /home/tenki/app/.ready", "timeoutSeconds": 5}}
				]
			}
		}
	}`)

	got := mustSpecProto(t, spec)
	if !proto.Equal(want, got) {
		t.Fatalf("spec mismatch:\nwant: %s\ngot:  %s", protojson.Format(want), protojson.Format(got))
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestTemplateSpecProcessComposeRuntime(t *testing.T) {
	spec := NewTemplateSpec().
		RuntimeEnv(map[string]string{"APP_ENV": "development"}).
		ProcessCompose("process-compose.yaml", ProcessComposeOptions{
			Workdir:  "/home/tenki/app",
			EnvFiles: []string{".env.template"},
			RunAt:    RunAtBoot,
		}).
		StopGrace(30 * time.Second)

	got := mustSpecProto(t, spec)
	runtime := got.Runtime
	if runtime.GetProcessCompose().GetConfigPath() != "process-compose.yaml" {
		t.Fatalf("config path = %q", runtime.GetProcessCompose().GetConfigPath())
	}
	if runtime.GetProcessCompose().GetWorkdir() != "/home/tenki/app" {
		t.Fatalf("workdir = %q", runtime.GetProcessCompose().GetWorkdir())
	}
	if got := runtime.GetProcessCompose().GetEnvFiles(); len(got) != 1 || got[0] != ".env.template" {
		t.Fatalf("env files = %v", got)
	}
	if runtime.GetRunAt() != sandboxv1.TemplateRuntimeRunAt_TEMPLATE_RUNTIME_RUN_AT_BOOT {
		t.Fatalf("run at = %v", runtime.GetRunAt())
	}
	if runtime.GetEnv()["APP_ENV"] != "development" {
		t.Fatalf("runtime env = %v", runtime.GetEnv())
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestTemplateSpecStepOperations(t *testing.T) {
	spec := NewTemplateSpec().
		WithGitContext(GitContext{Repo: "https://github.com/acme/app", Ref: "main"}).
		Run("make", RunStepOptions{Name: "Build", Workdir: "/home/tenki/app"}).
		RunArgs([]string{"go", "test", "./..."}).
		Copy("conf/app.conf", "/etc/app.conf", StepOptions{Name: "Install config"}).
		WriteFile("/etc/motd", "hi", WriteFileOptions{Mode: 0o644}).
		Mkdir("/var/app", MkdirOptions{Parents: true, Mode: 0o755}).
		Remove("/tmp/scratch", RemoveOptions{Recursive: true}).
		Rename("/tmp/a", "/tmp/b").
		Symlink("/usr/bin/python3", "/usr/local/bin/python").
		Apt("curl", "jq").
		Pip("requests").
		Npm("typescript").
		Bun("esbuild")

	got := mustSpecProto(t, spec)
	if len(got.Steps) != 12 {
		t.Fatalf("steps = %d", len(got.Steps))
	}
	if got.Steps[0].GetName() != "Build" || got.Steps[0].GetRun().GetWorkdir() != "/home/tenki/app" {
		t.Fatalf("run step = %v", got.Steps[0])
	}
	if argv := got.Steps[1].GetRun().GetArgv(); len(argv) != 3 || argv[0] != "go" {
		t.Fatalf("run argv step = %v", got.Steps[1])
	}
	if got.Steps[2].GetName() != "Install config" || got.Steps[2].GetCopy().GetSrc() != "conf/app.conf" {
		t.Fatalf("copy step = %v", got.Steps[2])
	}
	if got.Steps[3].GetWriteFile().GetMode() != 0o644 {
		t.Fatalf("write file mode = %v", got.Steps[3])
	}
	if !got.Steps[4].GetMkdir().GetParents() || got.Steps[4].GetMkdir().GetMode() != 0o755 {
		t.Fatalf("mkdir step = %v", got.Steps[4])
	}
	if !got.Steps[5].GetRemove().GetRecursive() {
		t.Fatalf("remove step = %v", got.Steps[5])
	}
	if got.Steps[6].GetRename().GetDest() != "/tmp/b" {
		t.Fatalf("rename step = %v", got.Steps[6])
	}
	if got.Steps[7].GetSymlink().GetTarget() != "/usr/bin/python3" {
		t.Fatalf("symlink step = %v", got.Steps[7])
	}
	if pkgs := got.Steps[8].GetApt().GetPackages(); len(pkgs) != 2 || pkgs[0] != "curl" {
		t.Fatalf("apt step = %v", got.Steps[8])
	}
	if got.Steps[9].GetPip() == nil || got.Steps[10].GetNpm() == nil || got.Steps[11].GetBun() == nil {
		t.Fatalf("package steps = %v", got.Steps[9:])
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

// Fluent methods return new values; a shared base spec is never mutated.
// The zero value and hostile inputs must never panic; problems surface as
// typed validation errors instead.
func TestTemplateSpecNeverPanics(t *testing.T) {
	var zero TemplateSpec
	spec := zero.
		FromImage("").
		WithGitContext(GitContext{}).
		Workdir("relative/path").
		Run("").
		RunArgs(nil).
		Copy("", "").
		WriteFile("", "").
		Mkdir("").
		Remove("").
		Rename("", "").
		Symlink("", "").
		Apt().
		BuildEnv(nil).
		RuntimeEnv(nil).
		Start("").
		SnapshotMode(SnapshotMode("bogus")).
		ReadyWhen(ReadyWhen{}).
		Resources(TemplateResources{CPUCores: -1})

	err := spec.Validate()
	var validationErr *TemplateSpecValidationError
	if !errors.As(err, &validationErr) {
		t.Fatalf("expected TemplateSpecValidationError, got %v", err)
	}
	if len(validationErr.Violations) < 10 {
		t.Fatalf("expected many violations, got %d: %v", len(validationErr.Violations), validationErr)
	}
	if _, jsonErr := spec.ToJSON(); jsonErr != nil {
		t.Fatalf("ToJSON on invalid spec: %v", jsonErr)
	}
}

func TestTemplateSpecJSONRoundTrip(t *testing.T) {
	spec := NewTemplateSpec().
		FromBaseImage(BaseImageV2).
		WithGitContext(GitContext{Repo: "https://github.com/acme/app", Ref: "main"}).
		Run("npm ci").
		Start("npm start")

	data, err := spec.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON: %v", err)
	}
	parsed, err := TemplateSpecFromJSON(data)
	if err != nil {
		t.Fatalf("FromJSON: %v", err)
	}
	roundTripped, err := parsed.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON roundtrip: %v", err)
	}
	if !proto.Equal(parsed.toProto(), spec.protoSpec()) {
		t.Fatalf("parsed proto mismatch:\n%s", data)
	}
	roundTripSpec, err := TemplateSpecFromJSON(roundTripped)
	if err != nil {
		t.Fatalf("FromJSON roundtrip: %v", err)
	}
	if !proto.Equal(roundTripSpec.toProto(), spec.protoSpec()) {
		t.Fatalf("roundtrip mismatch:\n%s\n%s", data, roundTripped)
	}
}

func TestTemplateSpecAuthoredJSONUsesShortEnumValues(t *testing.T) {
	spec := NewTemplateSpec().
		WithGitContext(GitContext{
			Repo:         "https://github.com/acme/app",
			Ref:          "main",
			CheckoutMode: CheckoutModeContents,
		}).
		BuildEnv(map[string]string{"KEEP": "TEMPLATE_SNAPSHOT_MODE_MEMORY"}).
		Start("npm start", StartOptions{
			RunAt:         RunAtBuild,
			RestartPolicy: RestartOnFailure,
		}).
		SnapshotMode(SnapshotModeMemory).
		ReadyWhen(ReadyWhen{
			Timeout:      60 * time.Second,
			PollInterval: 2 * time.Second,
			Checks: []ReadyCheck{
				ReadyPort(3000),
				ReadyHTTP("http://localhost:3000/health", 200, 204),
			},
		}).
		Resources(TemplateResources{CPUCores: 2, MemoryMB: 4096, DiskSizeGB: 10})

	data, err := spec.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON: %v", err)
	}
	var doc struct {
		Context struct {
			Checkout struct {
				Mode string `json:"mode"`
			} `json:"checkout"`
		} `json:"context"`
		Build struct {
			Env map[string]string `json:"env"`
		} `json:"build"`
		Runtime struct {
			RunAt         string `json:"runAt"`
			RestartPolicy string `json:"restartPolicy"`
			SnapshotMode  string `json:"snapshotMode"`
			ReadyWhen     struct {
				TimeoutSeconds      uint32 `json:"timeoutSeconds"`
				PollIntervalSeconds uint32 `json:"pollIntervalSeconds"`
				Checks              []struct {
					Port uint32 `json:"port"`
					HTTP struct {
						SuccessStatusCodes []uint32 `json:"successStatusCodes"`
					} `json:"http"`
				} `json:"checks"`
			} `json:"readyWhen"`
		} `json:"runtime"`
		Resources struct {
			CPUCores   int32 `json:"cpuCores"`
			MemoryMB   int32 `json:"memoryMb"`
			DiskSizeGB int32 `json:"diskSizeGb"`
		} `json:"resources"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("unmarshal authored JSON: %v", err)
	}
	if doc.Context.Checkout.Mode != "contents" || doc.Runtime.RunAt != "build" ||
		doc.Runtime.RestartPolicy != "on-failure" || doc.Runtime.SnapshotMode != "memory" {
		t.Fatalf("unexpected authored enum values: %+v", doc)
	}
	if doc.Build.Env["KEEP"] != "TEMPLATE_SNAPSHOT_MODE_MEMORY" {
		t.Fatalf("unrelated string was normalized: %+v", doc.Build.Env)
	}
	if doc.Runtime.ReadyWhen.TimeoutSeconds != 60 || doc.Runtime.ReadyWhen.PollIntervalSeconds != 2 ||
		len(doc.Runtime.ReadyWhen.Checks) != 2 || doc.Runtime.ReadyWhen.Checks[0].Port != 3000 ||
		!reflect.DeepEqual(doc.Runtime.ReadyWhen.Checks[1].HTTP.SuccessStatusCodes, []uint32{200, 204}) {
		t.Fatalf("unexpected authored numeric runtime values: %+v", doc.Runtime.ReadyWhen)
	}
	if doc.Resources.CPUCores != 2 || doc.Resources.MemoryMB != 4096 || doc.Resources.DiskSizeGB != 10 {
		t.Fatalf("unexpected authored numeric resource values: %+v", doc.Resources)
	}
}

func TestTemplateSpecFromJSONAcceptsShortAndProtobufEnumValues(t *testing.T) {
	for _, test := range []struct {
		name          string
		checkoutMode  string
		runAt         string
		restartPolicy string
		snapshotMode  string
		wantCheckout  sandboxv1.TemplateCheckoutMode
		wantRunAt     sandboxv1.TemplateRuntimeRunAt
		wantRestart   sandboxv1.TemplateRestartPolicy
		wantSnapshot  sandboxv1.TemplateSnapshotMode
	}{
		{
			name:          "short authored values",
			checkoutMode:  "contents",
			runAt:         "build",
			restartPolicy: "on-failure",
			snapshotMode:  "memory",
			wantCheckout:  sandboxv1.TemplateCheckoutMode_TEMPLATE_CHECKOUT_MODE_CONTENTS,
			wantRunAt:     sandboxv1.TemplateRuntimeRunAt_TEMPLATE_RUNTIME_RUN_AT_BUILD,
			wantRestart:   sandboxv1.TemplateRestartPolicy_TEMPLATE_RESTART_POLICY_ON_FAILURE,
			wantSnapshot:  sandboxv1.TemplateSnapshotMode_TEMPLATE_SNAPSHOT_MODE_MEMORY,
		},
		{
			name:          "protobuf enum values",
			checkoutMode:  "TEMPLATE_CHECKOUT_MODE_DIRECTORY",
			runAt:         "TEMPLATE_RUNTIME_RUN_AT_MANUAL",
			restartPolicy: "TEMPLATE_RESTART_POLICY_ALWAYS",
			snapshotMode:  "TEMPLATE_SNAPSHOT_MODE_FILESYSTEM",
			wantCheckout:  sandboxv1.TemplateCheckoutMode_TEMPLATE_CHECKOUT_MODE_DIRECTORY,
			wantRunAt:     sandboxv1.TemplateRuntimeRunAt_TEMPLATE_RUNTIME_RUN_AT_MANUAL,
			wantRestart:   sandboxv1.TemplateRestartPolicy_TEMPLATE_RESTART_POLICY_ALWAYS,
			wantSnapshot:  sandboxv1.TemplateSnapshotMode_TEMPLATE_SNAPSHOT_MODE_FILESYSTEM,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := fmt.Sprintf(`{
				"specVersion": "tenki.template.v1",
				"base": {"image": "sandbox"},
				"context": {
					"source": {"git": {"repo": "https://github.com/acme/app", "ref": "main"}},
					"checkout": {"mode": %q}
				},
				"runtime": {
					"runAt": %q,
					"restartPolicy": %q,
					"snapshotMode": %q,
					"start": {"command": "npm start"}
				}
			}`, test.checkoutMode, test.runAt, test.restartPolicy, test.snapshotMode)
			spec, err := TemplateSpecFromJSON([]byte(data))
			if err != nil {
				t.Fatalf("TemplateSpecFromJSON: %v", err)
			}
			got := spec.toProto()
			if got.GetContext().GetCheckout().GetMode() != test.wantCheckout ||
				got.GetRuntime().GetRunAt() != test.wantRunAt ||
				got.GetRuntime().GetRestartPolicy() != test.wantRestart ||
				got.GetRuntime().GetSnapshotMode() != test.wantSnapshot {
				t.Fatalf("unexpected protobuf enums: %v %v %v %v", got.GetContext().GetCheckout().GetMode(), got.GetRuntime().GetRunAt(), got.GetRuntime().GetRestartPolicy(), got.GetRuntime().GetSnapshotMode())
			}
			authored, err := spec.ToJSON()
			if err != nil {
				t.Fatalf("ToJSON: %v", err)
			}
			if strings.Contains(string(authored), "TEMPLATE_") {
				t.Fatalf("ToJSON retained protobuf enum name: %s", authored)
			}
		})
	}
}

func TestTemplateSpecFromJSONRejectsUnknownShortEnumValue(t *testing.T) {
	_, err := TemplateSpecFromJSON([]byte(`{
		"specVersion": "tenki.template.v1",
		"base": {"image": "sandbox"},
		"context": {
			"source": {"git": {"repo": "https://github.com/acme/app", "ref": "main"}},
			"checkout": {"mode": "content"}
		}
	}`))
	if err == nil {
		t.Fatal("expected unknown enum rejection")
	}
}

func TestTemplateSpecFromJSONRejectsUnknownFields(t *testing.T) {
	_, err := TemplateSpecFromJSON([]byte(`{"specVersion": "tenki.template.v1", "base": {"image": "sandbox"}, "bogusField": true}`))
	if err == nil {
		t.Fatal("expected unknown-field rejection")
	}
}

func TestTemplateSpecFromJSONAcceptsCanonicalFieldNames(t *testing.T) {
	parsed, err := TemplateSpecFromJSON([]byte(`{
		"specVersion": "tenki.template.v1",
		"base": {"image": "sandbox"},
		"workdir": "/home/tenki/app",
		"steps": [{"run": {"command": "npm ci", "timeoutSeconds": 1800}}]
	}`))
	if err != nil {
		t.Fatalf("FromJSON: %v", err)
	}
	got := mustSpecProto(t, parsed)
	if got.Steps[0].GetRun().GetTimeoutSeconds() != 1800 {
		t.Fatalf("timeout = %d", got.Steps[0].GetRun().GetTimeoutSeconds())
	}
	if err := parsed.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestTemplateSpecStartOptionsReadyWhenDefaultsTimeout(t *testing.T) {
	spec := NewTemplateSpec().StartArgs([]string{"npm", "start"}, StartOptions{
		ReadyWhen: []ReadyCheck{ReadyHTTP("http://localhost:3000/health")},
	})
	got := mustSpecProto(t, spec)
	if got.Runtime.GetReadyWhen().GetTimeoutSeconds() != 60 {
		t.Fatalf("default ready timeout = %d", got.Runtime.GetReadyWhen().GetTimeoutSeconds())
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestTemplateSpecJSONUsesCanonicalNames(t *testing.T) {
	data, err := NewTemplateSpec().SpecVersion(TemplateSpecVersion).FromBaseImage(BaseImageV1).Run("npm ci").ToJSON()
	if err != nil {
		t.Fatalf("ToJSON: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if doc["specVersion"] != "tenki.template.v1" {
		t.Fatalf("specVersion = %v", doc["specVersion"])
	}
	if _, ok := doc["base"].(map[string]any); !ok {
		t.Fatalf("base = %v", doc["base"])
	}
}

func Test_TemplateSpec_Validate(t *testing.T) {
	vectors := loadParityVectors(t)
	for _, tt := range vectors.StepNames {
		err := NewTemplateSpec().Run("true", RunStepOptions{Name: strings.Repeat("🌍", tt.Count)}).Validate()
		if (err == nil) != tt.Valid {
			t.Errorf("step name with %d code points: %v", tt.Count, err)
		}
	}
	for _, tt := range vectors.Commands {
		err := NewTemplateSpec().Run(strings.Repeat("🌍", tt.Count)).Validate()
		if (err == nil) != tt.Valid {
			t.Errorf("%d code points: %v", tt.Count, err)
		}
	}
	for _, tt := range vectors.TemplateSpecVersions {
		spec, err := TemplateSpecFromJSON([]byte(tt.Spec))
		if err != nil {
			t.Fatalf("%s: import: %v", tt.Name, err)
		}
		if err := spec.Validate(); (err == nil) != tt.Valid {
			t.Errorf("%s: %v", tt.Name, err)
		}
	}

	longPath := "/" + strings.Repeat("x", 4096)
	ignore := make([]string, 257)
	for index := range ignore {
		ignore[index] = "ignored"
	}
	ignore[0] = strings.Repeat("x", 4097)
	type v = TemplateSpecViolation
	tests := []struct {
		name string
		spec TemplateSpec
		want []TemplateSpecViolation
	}{
		{name: "When_the_spec_sets_no_version_or_base_then_should_leave_them_to_the_server", spec: NewTemplateSpec()},
		{name: "When_base_is_well_formed_then_should_leave_it_to_the_server", spec: NewTemplateSpec().FromBaseImage("v3")},
		{
			name: "When_base_is_malformed_then_should_report_a_base_violation",
			spec: NewTemplateSpec().FromBaseImage("V2"),
			want: []v{{Field: "base", Rule: "pattern", Message: baseNameViolation}},
		},
		{
			name: "When_a_loaded_base_version_is_malformed_then_should_report_it",
			spec: mustTemplateSpecFromJSON(t, `{"base":{"baseImageVersion":"V2"}}`),
			want: []v{{Field: "base.baseImageVersion", Rule: "pattern", Message: baseNameViolation}},
		},
		{
			name: "When_the_base_has_no_source_then_should_require_one",
			spec: mustTemplateSpecFromJSON(t, `{"base":{}}`),
			want: []v{{Field: "base", Rule: "required", Message: "exactly one base source is required"}},
		},
		{
			name: "When_the_snapshot_base_is_not_a_uuid_then_should_reject_it",
			spec: NewTemplateSpec().FromSnapshot("not-a-uuid"),
			want: []v{{Field: "base.snapshotId", Rule: "uuid", Message: "base snapshot ID must be a UUID"}},
		},
		{
			name: "When_copy_and_build_runtime_rules_break_then_should_collect_every_violation",
			spec: NewTemplateSpec().Copy("../escape", "relative/dest").Start("npm start", StartOptions{RunAt: RunAtBuild}).
				SnapshotMode(SnapshotModeMemory),
			want: []v{
				{Field: "steps[0].copy.src", Rule: "context_relative", Message: "path cannot traverse above the build context"},
				{Field: "steps[0].copy.dest", Rule: "absolute_path", Message: "path must be absolute"},
				{Field: "runtime.readyWhen", Rule: "build_requires_ready_when", Message: "build runtime requires readyWhen"},
			},
		},
		{
			name: "When_values_exceed_the_proto_constraints_then_should_mirror_them",
			spec: NewTemplateSpec().
				FromTemplate("not-a-uuid").
				Workdir(longPath).
				WithGitContext(GitContext{
					Repo: strings.Repeat("r", 4097), Ref: strings.Repeat("r", 1025), CheckoutDest: longPath,
					CheckoutMode: CheckoutModeDirectory, CheckoutName: strings.Repeat("n", 256), Ignore: ignore,
				}).
				Run(strings.Repeat("c", 65537), RunStepOptions{Name: strings.Repeat("n", 129)}).
				Copy(strings.Repeat("s", 4097), "/tmp/dest").
				Apt("curl", "curl", "--unsafe").
				ProcessCompose(strings.Repeat("p", 4097), ProcessComposeOptions{EnvFiles: []string{".env", ".env"}}).
				ReadyWhen(ReadyWhen{Timeout: time.Minute, Checks: []ReadyCheck{ReadyHTTP("http://localhost/ready", 99, 200, 200)}}),
			want: []v{
				{Field: "base.templateId", Rule: "uuid", Message: "base template ID must be a UUID"},
				{Field: "workdir", Rule: "max_len", Message: "path cannot exceed 4096 characters"},
				{Field: "context.source.git.repo", Rule: "length", Message: "must be between 1 and 4096 characters"},
				{Field: "context.source.git.ref", Rule: "length", Message: "must be between 1 and 1024 characters"},
				{Field: "context.checkout.dest", Rule: "max_len", Message: "path cannot exceed 4096 characters"},
				{Field: "context.checkout.name", Rule: "safe_name", Message: "checkout name must be a safe 1-255 character name"},
				{Field: "context.ignore", Rule: "max_items", Message: "at most 256 ignore rules are supported"},
				{Field: "context.ignore[0]", Rule: "length", Message: "must be between 0 and 4096 characters"},
				{Field: "steps[0].name", Rule: "length", Message: "must be between 1 and 128 characters"},
				{Field: "steps[0].run.command", Rule: "max_len", Message: "command cannot exceed 65536 characters"},
				{Field: "steps[1].copy.src", Rule: "max_len", Message: "path cannot exceed 4096 characters"},
				{Field: "steps[2].apt.packages", Rule: "unique", Message: "package names must be unique"},
				{Field: "steps[2].apt.packages[2]", Rule: "safe_name", Message: "package names cannot start with - or contain NUL"},
				{Field: "runtime.processCompose.configPath", Rule: "max_len", Message: "path cannot exceed 4096 characters"},
				{Field: "runtime.processCompose.envFiles", Rule: "unique", Message: "env files must be unique"},
				{
					Field: "runtime.readyWhen.checks[0].http.successStatusCodes[0]", Rule: "range",
					Message: "status codes must be between 100 and 599",
				},
				{Field: "runtime.readyWhen.checks[0].http.successStatusCodes", Rule: "unique", Message: "status codes must be unique"},
			},
		},
		{
			name: "When_a_boot_runtime_sets_a_snapshot_mode_then_should_reject_it",
			spec: NewTemplateSpec().Start("npm start", StartOptions{RunAt: RunAtBoot}).SnapshotMode(SnapshotModeMemory),
			want: []v{{Field: "runtime.snapshotMode", Rule: "build_runtime_only", Message: "snapshotMode is only valid when runAt is build"}},
		},
		{
			name: "When_a_runtime_has_no_entrypoint_then_should_require_one",
			spec: NewTemplateSpec().RuntimeEnv(map[string]string{"PORT": "3000"}),
			want: []v{{Field: "runtime", Rule: "entrypoint_required", Message: "a runtime requires a start command or process-compose config"}},
		},
		{
			name: "When_ready_checks_are_invalid_then_should_report_each",
			spec: NewTemplateSpec().Start("npm start", StartOptions{RunAt: RunAtBuild}).ReadyWhen(ReadyWhen{
				Timeout: time.Minute, Checks: []ReadyCheck{ReadyPort(0), ReadyHTTP("http://example.com/health"), ReadyExec("")},
			}),
			want: []v{
				{Field: "runtime.readyWhen.checks[0].port", Rule: "range", Message: "port must be between 1 and 65535"},
				{
					Field: "runtime.readyWhen.checks[1].http.url", Rule: "localhost_only",
					Message: "http checks must target localhost, 127.0.0.1, or [::1]",
				},
				{Field: "runtime.readyWhen.checks[2].exec", Rule: "command_or_argv", Message: "exactly one of command or argv is required"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.spec.Validate()

			var got []TemplateSpecViolation
			var validationErr *TemplateSpecValidationError
			if errors.As(err, &validationErr) {
				got = validationErr.Violations
			}
			if !reflect.DeepEqual(got, tt.want) || errors.Is(err, ErrTemplateSpecInvalid) != (len(tt.want) > 0) {
				t.Fatalf("Validate() = %v (%#v), want %#v", err, got, tt.want)
			}
		})
	}
}

func Test_TemplateSpec_FromBaseImage(t *testing.T) {
	t.Parallel()

	onBase := func(base, workdir string) *sandboxv1.TemplateBuildSpec {
		return &sandboxv1.TemplateBuildSpec{
			Base:    &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_BaseImageVersion{BaseImageVersion: base}},
			Workdir: workdir,
		}
	}
	tests := []struct {
		name            string
		spec            TemplateSpec
		want            *sandboxv1.TemplateBuildSpec
		wantInvalidBase bool
	}{
		{
			name: "When_base_is_well_formed_then_should_set_only_the_trimmed_base_version",
			spec: NewTemplateSpec().Workdir("/srv/app").FromBaseImage(" v2 "),
			want: onBase(BaseImageV2, "/srv/app"),
		},
		{
			name: "When_another_base_is_set_then_should_replace_it_and_keep_the_spec_version",
			spec: NewTemplateSpec().SpecVersion(TemplateSpecVersionSandbox).FromImage("acme/app:latest").FromBaseImage(BaseImageV2),
			want: &sandboxv1.TemplateBuildSpec{
				SpecVersion: TemplateSpecVersionSandbox,
				Base:        &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_BaseImageVersion{BaseImageVersion: BaseImageV2}},
			},
		},
		{
			name: "When_base_is_unknown_but_well_formed_then_should_leave_it_to_the_server",
			spec: NewTemplateSpec().FromBaseImage("v3"),
			want: onBase("v3", ""),
		},
		{
			name:            "When_base_is_malformed_then_should_keep_the_spec_and_mark_the_base_invalid",
			spec:            NewTemplateSpec().FromBaseImage(BaseImageV2).FromBaseImage("V2"),
			want:            onBase(BaseImageV2, ""),
			wantInvalidBase: true,
		},
		{
			name:            "When_base_is_blank_then_should_mark_the_base_invalid",
			spec:            NewTemplateSpec().FromBaseImage(" "),
			want:            &sandboxv1.TemplateBuildSpec{},
			wantInvalidBase: true,
		},
		{
			name:            "When_a_malformed_base_is_followed_by_a_blank_base_then_should_stay_invalid",
			spec:            NewTemplateSpec().FromBaseImage("V2").FromBaseImage(""),
			want:            &sandboxv1.TemplateBuildSpec{},
			wantInvalidBase: true,
		},
		{
			name:            "When_a_malformed_base_is_followed_by_other_settings_then_should_stay_invalid",
			spec:            NewTemplateSpec().FromBaseImage("V2").Workdir("/srv/app"),
			want:            &sandboxv1.TemplateBuildSpec{Workdir: "/srv/app"},
			wantInvalidBase: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := tt.spec.toProto()

			if !proto.Equal(got, tt.want) || tt.spec.invalidBase != tt.wantInvalidBase {
				t.Fatalf("got (%v, invalid=%v), want (%v, invalid=%v)", got, tt.spec.invalidBase, tt.want, tt.wantInvalidBase)
			}
		})
	}
}

func Test_TemplateSpec_FromImage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		spec TemplateSpec
		want *sandboxv1.TemplateBuildSpec
	}{
		{
			name: "When_an_image_is_set_then_should_use_it_trimmed",
			spec: NewTemplateSpec().FromImage(" acme/app:latest "),
			want: specOnImage("", "acme/app:latest"),
		},
		{
			name: "When_a_malformed_base_is_replaced_by_an_image_then_should_clear_the_mark",
			spec: NewTemplateSpec().FromBaseImage("V2").FromImage("acme/app:latest"),
			want: specOnImage("", "acme/app:latest"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := tt.spec.toProto()

			if !proto.Equal(got, tt.want) || tt.spec.invalidBase {
				t.Fatalf("got (%v, invalid=%v), want (%v, invalid=false)", got, tt.spec.invalidBase, tt.want)
			}
		})
	}
}

func Test_TemplateSpec_FromTemplate(t *testing.T) {
	t.Parallel()

	templateID := "01900000-0000-7000-8000-000000000001"
	tests := []struct {
		name string
		spec TemplateSpec
		want *sandboxv1.TemplateBuildSpec
	}{
		{
			name: "When_a_parent_template_is_set_then_should_use_its_trimmed_id",
			spec: NewTemplateSpec().FromTemplate(" " + templateID + " "),
			want: &sandboxv1.TemplateBuildSpec{
				Base: &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_TemplateId{TemplateId: templateID}},
			},
		},
		{
			name: "When_a_malformed_base_is_replaced_by_a_template_then_should_clear_the_mark",
			spec: NewTemplateSpec().FromBaseImage("V2").FromTemplate(templateID),
			want: &sandboxv1.TemplateBuildSpec{
				Base: &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_TemplateId{TemplateId: templateID}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := tt.spec.toProto()

			if !proto.Equal(got, tt.want) || tt.spec.invalidBase {
				t.Fatalf("got (%v, invalid=%v), want (%v, invalid=false)", got, tt.spec.invalidBase, tt.want)
			}
		})
	}
}

func Test_TemplateSpec_FromSnapshot(t *testing.T) {
	t.Parallel()

	snapshotID := "01900000-0000-7000-8000-000000000002"
	tests := []struct {
		name string
		spec TemplateSpec
		want *sandboxv1.TemplateBuildSpec
	}{
		{
			name: "When_a_parent_snapshot_is_set_then_should_use_its_trimmed_id",
			spec: NewTemplateSpec().FromSnapshot(" " + snapshotID + " "),
			want: &sandboxv1.TemplateBuildSpec{
				Base: &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_SnapshotId{SnapshotId: snapshotID}},
			},
		},
		{
			name: "When_a_malformed_base_is_replaced_by_a_snapshot_then_should_clear_the_mark",
			spec: NewTemplateSpec().FromBaseImage("V2").FromSnapshot(snapshotID),
			want: &sandboxv1.TemplateBuildSpec{
				Base: &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_SnapshotId{SnapshotId: snapshotID}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := tt.spec.toProto()

			if !proto.Equal(got, tt.want) || tt.spec.invalidBase {
				t.Fatalf("got (%v, invalid=%v), want (%v, invalid=false)", got, tt.spec.invalidBase, tt.want)
			}
		})
	}
}

func Test_TemplateSpec_with(t *testing.T) {
	t.Parallel()

	runStep := func(command string) *sandboxv1.TemplateStep {
		return &sandboxv1.TemplateStep{Operation: &sandboxv1.TemplateStep_Run{Run: &sandboxv1.TemplateRunStep{Command: command}}}
	}
	base := NewTemplateSpec().FromImage("acme/app:latest").BuildEnv(map[string]string{"A": "1"})
	tests := []struct {
		name            string
		spec            TemplateSpec
		want            *sandboxv1.TemplateBuildSpec
		wantInvalidBase bool
	}{
		{
			name: "When_a_spec_is_branched_then_should_leave_the_original_unchanged",
			spec: func() TemplateSpec { _ = base.Run("left").BuildEnv(map[string]string{"B": "2"}); return base }(),
			want: &sandboxv1.TemplateBuildSpec{
				Base:  &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_Image{Image: "acme/app:latest"}},
				Build: &sandboxv1.TemplateBuildConfig{Env: map[string]string{"A": "1"}},
			},
		},
		{
			name: "When_a_branch_adds_a_step_then_should_carry_only_its_own_step",
			spec: base.Run("right"),
			want: &sandboxv1.TemplateBuildSpec{
				Base:  &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_Image{Image: "acme/app:latest"}},
				Build: &sandboxv1.TemplateBuildConfig{Env: map[string]string{"A": "1"}},
				Steps: []*sandboxv1.TemplateStep{runStep("right")},
			},
		},
		{
			name:            "When_the_base_is_marked_invalid_then_should_carry_the_mark",
			spec:            NewTemplateSpec().FromBaseImage("V2").Workdir("/srv/app"),
			want:            &sandboxv1.TemplateBuildSpec{Workdir: "/srv/app"},
			wantInvalidBase: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := tt.spec.toProto()

			if !proto.Equal(got, tt.want) || tt.spec.invalidBase != tt.wantInvalidBase {
				t.Fatalf("got (%v, invalid=%v), want (%v, invalid=%v)", got, tt.spec.invalidBase, tt.want, tt.wantInvalidBase)
			}
		})
	}
}

func specOnImage(version, image string) *sandboxv1.TemplateBuildSpec {
	return &sandboxv1.TemplateBuildSpec{
		SpecVersion: version,
		Base:        &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_Image{Image: image}},
	}
}

func Test_TemplateSpec_SpecVersion(t *testing.T) {
	t.Parallel()

	parentID := "8d995c1c-8e24-4b3a-a8ab-a00316357385"
	tests := []struct {
		name string
		spec TemplateSpec
		want *sandboxv1.TemplateBuildSpec
	}{
		{
			name: "When_a_v2_parent_template_sets_the_sandbox_spec_then_should_keep_the_parent",
			spec: NewTemplateSpec().FromTemplate(parentID).SpecVersion(" sandbox.template.v1 "),
			want: &sandboxv1.TemplateBuildSpec{
				SpecVersion: TemplateSpecVersionSandbox,
				Base:        &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_TemplateId{TemplateId: parentID}},
			},
		},
		{
			name: "When_a_version_is_set_on_a_base_then_should_keep_the_base",
			spec: NewTemplateSpec().FromBaseImage(BaseImageV2).SpecVersion(TemplateSpecVersionSandbox),
			want: &sandboxv1.TemplateBuildSpec{
				SpecVersion: TemplateSpecVersionSandbox,
				Base:        &sandboxv1.TemplateBase{Source: &sandboxv1.TemplateBase_BaseImageVersion{BaseImageVersion: BaseImageV2}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := tt.spec.toProto()

			if !proto.Equal(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_TemplateSpec_ToJSON_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		base := NewTemplateSpec()
		before, err := base.ToJSON()
		if err != nil {
			t.Fatal(err)
		}
		spec := base.Run("echo " + rapid.String().Draw(t, "command"))
		if err := spec.Validate(); err != nil {
			t.Fatal(err)
		}
		raw, err := spec.ToJSON()
		if err != nil {
			t.Fatal(err)
		}
		restored, err := TemplateSpecFromJSON(raw)
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(spec.toProto(), restored.toProto()) {
			t.Fatalf("round trip changed %s", raw)
		}
		after, err := base.ToJSON()
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("base changed: %s, %v", after, err)
		}
		if err := base.Run("").Validate(); err == nil {
			t.Fatal("blank command accepted")
		}
	})
}

func Fuzz_normalizeTemplateSpecJSON(f *testing.F) {
	f.Add([]byte(`{"base":{"image":"sandbox"}}`))
	f.Add([]byte(`{"runtime":{"runAt":"boot"}}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, authored := range []bool{false, true} {
			raw, err := normalizeTemplateSpecJSON(data, authored)
			if err != nil {
				continue
			}
			again, err := normalizeTemplateSpecJSON(raw, authored)
			if err != nil || !json.Valid(raw) || !bytes.Equal(raw, again) {
				t.Fatalf("unstable JSON: %q %v", raw, err)
			}
		}
	})
}

type templateWarningHandler struct {
	sandboxv1connect.UnimplementedSandboxServiceHandler
}

var deprecatedSpecVersionWarning = []*sandboxv1.TemplateWarning{{
	Code:    sandboxv1.TemplateWarningCode_TEMPLATE_WARNING_CODE_SPEC_VERSION_DEPRECATED,
	Message: "specVersion is deprecated",
}}

func (templateWarningHandler) CreateTemplate(
	context.Context, *connect.Request[sandboxv1.CreateTemplateRequest],
) (*connect.Response[sandboxv1.CreateTemplateResponse], error) {
	return connect.NewResponse(&sandboxv1.CreateTemplateResponse{
		Template: &sandboxv1.Template{Id: "template-1"}, Warnings: deprecatedSpecVersionWarning,
	}), nil
}

func (templateWarningHandler) UpdateTemplate(
	context.Context, *connect.Request[sandboxv1.UpdateTemplateRequest],
) (*connect.Response[sandboxv1.UpdateTemplateResponse], error) {
	return connect.NewResponse(&sandboxv1.UpdateTemplateResponse{
		Template: &sandboxv1.Template{Id: "template-1"}, Warnings: deprecatedSpecVersionWarning,
	}), nil
}

func (templateWarningHandler) BuildTemplate(
	context.Context, *connect.Request[sandboxv1.BuildTemplateRequest],
) (*connect.Response[sandboxv1.BuildTemplateResponse], error) {
	return connect.NewResponse(&sandboxv1.BuildTemplateResponse{
		Build: &sandboxv1.TemplateBuild{Id: "build-1", TemplateId: "template-1"}, Warnings: deprecatedSpecVersionWarning,
	}), nil
}

func TestTemplateCallsRetainAndEmitWarnings(t *testing.T) {
	t.Parallel()

	mux := http.NewServeMux()
	mux.Handle(sandboxv1connect.NewSandboxServiceHandler(templateWarningHandler{}))
	server := httptest.NewUnstartedServer(mux)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	var emitted []SandboxWarning
	client, err := New(WithAuthToken("tk_test"), WithBaseURL(server.URL), WithWarningHandler(func(warning SandboxWarning) {
		emitted = append(emitted, warning)
	}))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()
	spec := NewTemplateSpec()

	created, err := client.CreateTemplate(ctx, WithTemplateName("app"), WithTemplateSpec(spec))
	if err != nil {
		t.Fatalf("CreateTemplate: %v", err)
	}
	updated, err := client.UpdateTemplate(ctx, created, WithTemplateSpec(spec))
	if err != nil {
		t.Fatalf("UpdateTemplate: %v", err)
	}
	build, err := client.BuildTemplate(ctx, created)
	if err != nil {
		t.Fatalf("BuildTemplate: %v", err)
	}

	for name, warnings := range map[string][]SandboxWarning{
		"create": created.Warnings, "update": updated.Warnings, "build": build.Warnings,
	} {
		if len(warnings) != 1 || warnings[0].Code != SandboxWarningCodeSpecVersionDeprecated {
			t.Fatalf("%s warnings = %#v", name, warnings)
		}
	}
	if len(emitted) != 3 {
		t.Fatalf("emitted %d warnings, want 3", len(emitted))
	}
}

func Test_TemplateSpec_FromBaseImage_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		padding := rapid.StringMatching(`[ \t]{0,3}`)
		valid := padding.Draw(t, "before") + rapid.StringMatching(baseNamePattern.String()).Draw(t, "base") + padding.Draw(t, "after")
		if err := NewTemplateSpec().FromBaseImage(valid).Validate(); err != nil {
			t.Fatalf("FromBaseImage(%q) = %v, want a valid spec", valid, err)
		}

		invalid := rapid.String().Filter(func(base string) bool { return !wellFormedBase(strings.TrimSpace(base)) }).Draw(t, "invalid")
		marked := NewTemplateSpec().FromBaseImage(invalid)
		var validationErr *TemplateSpecValidationError
		if !errors.As(marked.Validate(), &validationErr) || validationErr.Violations[0].Field != "base" {
			t.Fatalf("FromBaseImage(%q) = %v, want a base violation", invalid, marked.Validate())
		}
		if err := marked.FromImage("acme/app:latest").Validate(); err != nil {
			t.Fatalf("FromBaseImage(%q).FromImage = %v, want the mark cleared", invalid, err)
		}
	})
}

func Test_TemplateSpec_Validate_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		version := rapid.StringMatching(`[a-z][a-z0-9.]{0,15}\.v[0-9]`).Draw(t, "version")
		image := rapid.StringMatching(`[a-z0-9-]{1,10}(/[a-z0-9-]{1,10})?(:[a-z0-9.]{1,5})?`).Draw(t, "image")

		if err := NewTemplateSpec().FromImage(image).SpecVersion(version).Validate(); err != nil {
			t.Fatalf("FromImage(%q).SpecVersion(%q) = %v, want the pair left to the server", image, version, err)
		}
	})
}

func Test_directRuntimeProto(t *testing.T) {
	t.Parallel()

	omitted, err := TemplateSpecFromJSON([]byte(`{"runtime":{"start":{"command":"npm start"}}}`))
	if err != nil {
		t.Fatalf("TemplateSpecFromJSON: %v", err)
	}
	sourceless, err := TemplateSpecFromJSON([]byte(`{"base":{},"runtime":{"start":{"command":"npm start"}}}`))
	if err != nil {
		t.Fatalf("TemplateSpecFromJSON: %v", err)
	}
	start := &sandboxv1.TemplateRuntime{Entrypoint: &sandboxv1.TemplateRuntime_Start{Start: &sandboxv1.TemplateStartRuntime{Command: "npm start"}}}
	tests := []struct {
		name    string
		spec    TemplateSpec
		want    *sandboxv1.TemplateRuntime
		wantErr string
	}{
		{name: "When_the_spec_sets_no_base_then_should_return_the_runtime", spec: NewTemplateSpec().Start("npm start"), want: start},
		{name: "When_the_spec_has_no_base_then_should_return_the_runtime", spec: omitted, want: start},
		{name: "When_the_base_has_no_source_then_should_return_the_runtime", spec: sourceless, want: start},
		{
			name:    "When_the_spec_sets_another_base_then_should_point_to_FromBaseImage",
			spec:    NewTemplateSpec().FromBaseImage(BaseImageV2).Start("npm start"),
			wantErr: "sandbox: direct runtime accepts runtime settings only; configure the launch image, base (FromBaseImage) and resources on Create",
		},
		{name: "When_the_spec_keeps_the_old_default_base_then_should_return_the_runtime", spec: NewTemplateSpec().FromImage("sandbox").Start("npm start"), want: start},
		{
			name:    "When_the_base_is_malformed_then_should_report_it",
			spec:    NewTemplateSpec().FromBaseImage("V2").Start("npm start"),
			wantErr: "sandbox: template spec invalid: base: " + baseNameViolation,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := directRuntimeProto(tt.spec)

			gotErr := ""
			if err != nil {
				gotErr = err.Error()
			}
			if gotErr != tt.wantErr || !proto.Equal(got, tt.want) {
				t.Fatalf("got (%v, err=%q), want (%v, err=%q)", got, gotErr, tt.want, tt.wantErr)
			}
		})
	}
}
