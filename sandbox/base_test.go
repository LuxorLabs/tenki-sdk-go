package sandbox

import (
	"strings"
	"testing"
)

func Test_wellFormedBase(t *testing.T) {
	t.Parallel()

	for _, vector := range loadParityVectors(t).CreateBases {
		name := "When_the_base_is_" + vector.FromBaseImage + "_then_should_reject_it"
		if vector.Valid {
			name = "When_the_base_is_" + vector.FromBaseImage + "_then_should_accept_it"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := wellFormedBase(strings.TrimSpace(vector.FromBaseImage))

			if got != vector.Valid {
				t.Fatalf("wellFormedBase(%q) = %v, want %v", vector.FromBaseImage, got, vector.Valid)
			}
		})
	}
}
