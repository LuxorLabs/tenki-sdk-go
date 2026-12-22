package sandbox

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func Test_FromBaseImage(t *testing.T) {
	t.Parallel()

	type result struct {
		fromBaseImage    string
		fromBaseImageSet bool
	}
	tests := []struct {
		name string
		base string
		want result
	}{
		{name: "When_the_base_is_v2_then_should_set_it", base: BaseImageV2, want: result{fromBaseImage: BaseImageV2, fromBaseImageSet: true}},
		{name: "When_the_base_has_surrounding_space_then_should_trim_it", base: " v1 ", want: result{fromBaseImage: BaseImageV1, fromBaseImageSet: true}},
		{name: "When_the_base_is_blank_then_should_mark_it_set_for_validation", base: " ", want: result{fromBaseImageSet: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := defaultCreateConfig(nil)

			FromBaseImage(tt.base).applyCreate(&cfg)

			if got := (result{fromBaseImage: cfg.fromBaseImage, fromBaseImageSet: cfg.fromBaseImageSet}); got != tt.want {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func Test_WithDirectRuntime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		spec            TemplateSpec
		wantInvalidBase bool
	}{
		{name: "When_the_runtime_spec_is_valid_then_should_keep_a_copy", spec: NewTemplateSpec().Start("npm start")},
		{
			name:            "When_the_runtime_spec_has_a_malformed_base_then_should_keep_the_mark",
			spec:            NewTemplateSpec().FromBaseImage("V2").Start("npm start"),
			wantInvalidBase: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := defaultCreateConfig(nil)

			WithDirectRuntime(tt.spec).applyCreate(&cfg)

			got := cfg.directRuntime
			if got == nil || !proto.Equal(got.spec, tt.spec.toProto()) || got.spec == tt.spec.spec || got.invalidBase != tt.wantInvalidBase {
				t.Fatalf("got %+v, want a copy of %v with invalidBase=%v", got, tt.spec.toProto(), tt.wantInvalidBase)
			}
		})
	}
}
