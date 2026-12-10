package sandbox

import (
	"errors"
	"testing"
)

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
