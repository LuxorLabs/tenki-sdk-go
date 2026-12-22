package sandbox

import "regexp"

// Base image versions; the engine decides which ones a workspace may use.
const (
	BaseImageV1 = "v1"
	BaseImageV2 = "v2"
)

const baseImageSandbox = "sandbox"

// baseNamePattern is the syntax of a base name; which names exist is the engine's call.
var baseNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,31}$`)

const baseNameViolation = "Not a valid sandbox base version"

func wellFormedBase(base string) bool {
	return baseNamePattern.MatchString(base)
}
