package sandbox

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"connectrpc.com/connect"
	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

func TestTemplateSpecStartFromImage(t *testing.T) {
	base, err := TemplateSpecFromJSON([]byte(`{"specVersion":"tenki.template.v1","base":{"containerImage":{"ref":"nginx:1.27"}}}`))
	if err != nil {
		t.Fatalf("TemplateSpecFromJSON: %v", err)
	}
	spec := base.StartFromImage(StartOptions{RunAt: RunAtBuild, ReadyWhen: []ReadyCheck{ReadyPort(80)}})
	start := mustSpecProto(t, spec).GetRuntime().GetStart()
	if !start.GetFromImage() || start.GetCommand() != "" || len(start.GetArgv()) != 0 {
		t.Fatalf("start = %v, want from_image only", start)
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	assertViolation := func(spec TemplateSpec, field, rule string) {
		t.Helper()
		var validationErr *TemplateSpecValidationError
		if err := spec.Validate(); !errors.As(err, &validationErr) {
			t.Fatalf("expected validation error, got %v", err)
		}
		for _, violation := range validationErr.Violations {
			if violation.Field == field && violation.Rule == rule {
				return
			}
		}
		t.Fatalf("missing %s %s in %v", field, rule, validationErr.Violations)
	}
	assertViolation(NewTemplateSpec().StartFromImage(), "runtime.start.fromImage", "container_image_base")

	mixed, err := TemplateSpecFromJSON([]byte(`{"specVersion":"tenki.template.v1","base":{"containerImage":{"ref":"nginx:1.27"}},` +
		`"runtime":{"start":{"fromImage":true,"command":"nginx"}}}`))
	if err != nil {
		t.Fatalf("TemplateSpecFromJSON: %v", err)
	}
	assertViolation(mixed, "runtime.start", "from_image_exclusive")
}

func TestTemplateSpecFromContainerImage(t *testing.T) {
	spec := NewTemplateSpec().
		FromContainerImage(" ubuntu:24.04 ", ContainerImageOptions{Platform: "linux/amd64", User: "app", Env: map[string]string{"APP_MODE": "template"}}).
		Run("apt-get update")
	data, err := spec.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON: %v", err)
	}
	// Same document as the TypeScript and Python container image serialization tests.
	want := `{"specVersion":"tenki.template.v1","base":{"containerImage":{"ref":"ubuntu:24.04","platform":"linux/amd64","user":"app","env":{"APP_MODE":"template"}}},"steps":[{"run":{"command":"apt-get update"}}]}`
	if !jsonEqual(t, data, []byte(want)) {
		t.Fatalf("ToJSON = %s, want %s", data, want)
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	image := mustSpecProto(t, NewTemplateSpec().FromContainerImage("ubuntu:24.04")).GetBase().GetContainerImage()
	if image.GetRef() != "ubuntu:24.04" || image.GetPlatform() != "" || image.GetUser() != "" {
		t.Fatalf("container image = %v, want ref only", image)
	}
	if got := mustSpecProto(t, NewTemplateSpec().FromImage("ubuntu:24.04")).GetBase().GetImage(); got != "ubuntu:24.04" {
		t.Fatalf("FromImage base = %q, want the Luxor image source", got)
	}

	var validationErr *TemplateSpecValidationError
	if err := NewTemplateSpec().FromContainerImage(" ").Validate(); !errors.As(err, &validationErr) ||
		validationErr.Violations[0].Field != "base.containerImage.ref" {
		t.Fatalf("Validate empty ref = %v", err)
	}
	for name, env := range map[string]map[string]string{
		"invalid name": {"1BAD": "v"}, "long value": {"A": strings.Repeat("v", 8193)}, "NUL": {"A": "a\x00b"},
	} {
		err := NewTemplateSpec().FromContainerImage("ubuntu:24.04", ContainerImageOptions{Env: env}).Validate()
		if !errors.As(err, &validationErr) || validationErr.Violations[0].Field != "base.containerImage.env" {
			t.Fatalf("Validate %s = %v", name, err)
		}
	}
}

func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var left, right any
	if err := json.Unmarshal(a, &left); err != nil {
		t.Fatalf("unmarshal %s: %v", a, err)
	}
	if err := json.Unmarshal(b, &right); err != nil {
		t.Fatalf("unmarshal %s: %v", b, err)
	}
	return reflect.DeepEqual(left, right)
}

func TestContainerImageErrors(t *testing.T) {
	rpc := func(code connect.Code, message string) error {
		return mapError(connect.NewError(code, errors.New(message)))
	}
	pull := rpc(connect.CodeFailedPrecondition, "IMAGE_NOT_FOUND: index.docker.io/library/nope:1 was not found")
	var imageErr *ContainerImageError
	if !errors.As(pull, &imageErr) || imageErr.Code != "IMAGE_NOT_FOUND" || imageErr.Build != nil {
		t.Fatalf("pull = %#v", pull)
	}
	if !errors.Is(pull, ErrContainerImagePullFailed) || !errors.Is(pull, ErrTemplateBuildFailed) {
		t.Fatalf("pull does not match its kinds: %v", pull)
	}
	if !errors.Is(rpc(connect.CodeFailedPrecondition, "IMAGE_PLATFORM_UNSUPPORTED: no linux/amd64 image"), ErrContainerImageUnsupported) {
		t.Fatal("platform rejection is not ErrContainerImageUnsupported")
	}
	if !errors.Is(rpc(connect.CodeFailedPrecondition, "IMAGE_REGISTRY_AUTH_FAILED: the registry rejected it"), ErrContainerImagePullFailed) {
		t.Fatal("a rejected registry credential is not ErrContainerImagePullFailed")
	}
	if !errors.Is(rpc(connect.CodeUnavailable, "IMAGE_REGISTRY_UNAVAILABLE: could not resolve x"), ErrUnavailable) {
		t.Fatal("registry outage is not ErrUnavailable")
	}
	if !errors.Is(rpc(connect.CodeFailedPrecondition, "IMAGE_SOMETHING_NEW: x"), ErrInvalidState) {
		t.Fatal("unknown image code is not ErrInvalidState")
	}

	failed := func(code string) error {
		return templateBuildFailedError(&TemplateBuild{State: TemplateBuildStateFailed, Failure: &TemplateBuildFailure{Code: code, Message: "m"}})
	}
	tooLarge := failed("IMAGE_TOO_LARGE")
	var buildErr *TemplateBuildFailedError
	if !errors.Is(tooLarge, ErrContainerImageTooLarge) || !errors.As(tooLarge, &buildErr) || buildErr.Build.Failure.Code != "IMAGE_TOO_LARGE" {
		t.Fatalf("too large = %#v", tooLarge)
	}
	if tooLarge.Error() != "sandbox: container image too large: m" {
		t.Fatalf("Error() = %q", tooLarge.Error())
	}
	for code, kind := range map[string]error{
		"IMAGE_DISK_TOO_SMALL": ErrContainerImageTooLarge,
		"IMAGE_NO_SHELL":       ErrContainerImageUnsupported,
		"IMAGE_PULL_FAILED":    ErrContainerImagePullFailed,
	} {
		if !errors.Is(failed(code), kind) {
			t.Fatalf("%s does not match %v", code, kind)
		}
	}
	other := failed("IMAGE_USER_UNKNOWN")
	if errors.As(other, &imageErr) || !errors.As(other, &buildErr) {
		t.Fatalf("IMAGE_USER_UNKNOWN = %#v, want a plain TemplateBuildFailedError", other)
	}
}

func TestTemplateBuildProvenanceContainerImage(t *testing.T) {
	digest := "sha256:" + strings.Repeat("d", 64)
	ref := "index.docker.io/library/ubuntu:24.04"
	build := templateBuildFromProto(&sandboxv1.TemplateBuild{Provenance: &sandboxv1.TemplateBuildProvenance{
		ContainerImageRef: &ref, ContainerImageDigest: &digest,
	}})
	if build.Provenance.ContainerImageRef != ref || build.Provenance.ContainerImageDigest != digest {
		t.Fatalf("provenance = %#v", build.Provenance)
	}
}
