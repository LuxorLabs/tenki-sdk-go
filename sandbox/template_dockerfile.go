package sandbox

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	sandboxv1 "go.luxor.ai/sandbox/internal/proto/tenki/sandbox/v1"
)

const maxDockerfileBytes = 262144

var (
	dockerfileDirective = regexp.MustCompile(`(?i)^#\s*(syntax|check|escape)\s*=\s*(.+)$`)
	contextInstruction  = regexp.MustCompile(`(?i)^(COPY|ADD)[ \t\v\f\r]`)
	runHeredoc          = regexp.MustCompile(`(?i)^RUN[\s\v\x85\pZ]+(?:--(?:''|"")*[\s\v\x85\pZ]+)?<<(-?)["']?([^<"' \t\f\r]+)["']?$`)
	shellLiteral        = regexp.MustCompile(`\\.|'[^']*'|"(?:[^"\\]|\\.)*"`)
	heredocWord         = regexp.MustCompile(`[\s\v\x85\pZ][0-9]*<<[^<\s\v\x85\pZ]`)
)

// Match logical instructions and the single whole-command RUN heredoc supported by the server.
func dockerfileReadsContext(content string) bool {
	escape := "\\"
	directives := true
	var instruction strings.Builder
	var terminator string
	var chomp bool
	for raw := range strings.SplitSeq(strings.TrimPrefix(content, "\uFEFF"), "\n") {
		line := strings.TrimRight(raw, "\r")
		if terminator != "" {
			if chomp {
				line = strings.TrimLeft(line, "\t")
			}
			if line == terminator {
				terminator = ""
			}
			continue
		}

		trimmed := strings.TrimSpace(line)
		if directives {
			m := dockerfileDirective.FindStringSubmatch(trimmed)
			directives = m != nil
			if directives && strings.EqualFold(m[1], "escape") && m[2] == "`" {
				escape = "`"
			}
		}
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		line = strings.TrimRight(line, " \t")
		if strings.HasSuffix(line, escape) && !strings.HasSuffix(line, escape+escape) {
			instruction.WriteString(line[:len(line)-1])
			continue
		}
		instruction.WriteString(line)
		cmd := strings.TrimSpace(instruction.String())
		instruction.Reset()
		if contextInstruction.MatchString(cmd) {
			return true
		}
		if m := runHeredoc.FindStringSubmatch(cmd); m != nil {
			chomp, terminator = m[1] == "-", m[2]
		} else if len(cmd) > 3 && strings.EqualFold(cmd[:3], "RUN") && strings.Contains(cmd, "<<") {
			// The server rejects embedded heredocs. Never infer an upload from their bodies.
			if heredocWord.MatchString(shellLiteral.ReplaceAllString(cmd, "_")) {
				return false
			}
		}
	}
	return contextInstruction.MatchString(strings.TrimSpace(instruction.String()))
}

// DockerfileOptions configures FromDockerfile.
type DockerfileOptions struct {
	// Context is the directory COPY and ADD read, uploaded when the template is created or updated. Empty means the
	// Dockerfile's directory, or the current directory for Dockerfile text, when the Dockerfile has COPY or ADD.
	Context string
	// BuildArgs set ARG values. They are stored with the template; pass secrets as build secrets instead.
	BuildArgs map[string]string
	// Credential accepts a registry credential ID (credential.ID) for a private FROM image.
	// Empty uses the workspace credential for the registry, if any.
	Credential string
}

// FromDockerfile builds the template from a single-stage Dockerfile, given as a path or as its text. FROM becomes the
// container image base, RUN, COPY, ADD and WORKDIR run in order with the USER and ENV in effect, and CMD or
// ENTRYPOINT becomes the start command. The server rejects instructions it cannot translate, naming their line.
func (s TemplateSpec) FromDockerfile(pathOrContent string, opts ...DockerfileOptions) TemplateSpec {
	options := firstOption(opts)
	content, dir, err := readDockerfile(pathOrContent)
	next := s.with(func(spec *sandboxv1.TemplateBuildSpec) {
		spec.Base = nil
		spec.Context = nil
		spec.Dockerfile = &sandboxv1.TemplateDockerfile{
			Content: content, BuildArgs: cloneStringMap(options.BuildArgs), CredentialId: strings.TrimSpace(options.Credential),
		}
	})
	next.readErr, next.local = err, nil
	switch {
	case options.Context != "":
		next.local = &LocalContext{Dir: options.Context}
	case dockerfileReadsContext(content):
		next.local = &LocalContext{Dir: dir}
	}
	return next
}

// Missing paths and directories are treated as inline text. Only regular files can be read.
func readDockerfile(pathOrContent string) (content, dir string, err error) {
	if strings.ContainsAny(pathOrContent, "\n\r") {
		return pathOrContent, "", nil
	}
	info, statErr := os.Stat(pathOrContent)
	if errors.Is(statErr, fs.ErrNotExist) || (statErr == nil && info.IsDir()) {
		return pathOrContent, "", nil
	}
	if statErr != nil {
		return "", "", fmt.Errorf("sandbox: read Dockerfile %s: %w", pathOrContent, statErr)
	}
	if !info.Mode().IsRegular() {
		return "", "", fmt.Errorf("sandbox: Dockerfile %s is not a regular file", pathOrContent)
	}
	if info.Size() > maxDockerfileBytes {
		return "", "", fmt.Errorf("sandbox: Dockerfile %s is larger than %d bytes", pathOrContent, maxDockerfileBytes)
	}
	file, err := os.OpenFile(pathOrContent, os.O_RDONLY|dockerfileNonblock, 0)
	if err != nil {
		return "", "", fmt.Errorf("sandbox: read Dockerfile %s: %w", pathOrContent, err)
	}
	defer func() { _ = file.Close() }()
	content, err = readDockerfileContent(file)
	if err != nil {
		return "", "", err
	}
	return content, filepath.Dir(pathOrContent), nil
}

func readDockerfileContent(file *os.File) (string, error) {
	info, err := file.Stat()
	if err != nil {
		return "", fmt.Errorf("sandbox: read Dockerfile %s: %w", file.Name(), err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("sandbox: Dockerfile %s is not a regular file", file.Name())
	}
	data, err := io.ReadAll(io.LimitReader(file, maxDockerfileBytes+1))
	if err != nil {
		return "", fmt.Errorf("sandbox: read Dockerfile %s: %w", file.Name(), err)
	}
	if len(data) > maxDockerfileBytes {
		return "", fmt.Errorf("sandbox: Dockerfile %s is larger than %d bytes", file.Name(), maxDockerfileBytes)
	}
	return string(data), nil
}

func validateTemplateSpecDockerfile(spec *sandboxv1.TemplateBuildSpec, add func(field, rule, message string)) {
	dockerfile := spec.Dockerfile
	if dockerfile == nil {
		return
	}
	if len(spec.Steps) > 0 {
		add("steps", "dockerfile_conflict", "steps cannot be combined with a Dockerfile: its RUN, COPY and ADD instructions are the steps")
	}
	if spec.Workdir != "" {
		add("workdir", "dockerfile_conflict", "workdir cannot be combined with a Dockerfile: use WORKDIR")
	}
	if spec.GetContext().GetSource().GetGit() != nil {
		add("context.source.git", "dockerfile_conflict", "a Dockerfile reads an uploaded build context, not a Git context")
	}
	if strings.TrimSpace(dockerfile.Content) == "" {
		add("dockerfile.content", "required", "Dockerfile content cannot be empty")
	}
	if len(dockerfile.Content) > maxDockerfileBytes {
		add("dockerfile.content", "max_bytes", fmt.Sprintf("Dockerfile content supports at most %d bytes", maxDockerfileBytes))
	}
	if len(dockerfile.BuildArgs) > 64 {
		add("dockerfile.buildArgs", "max_pairs", "Dockerfile build args support at most 64 entries")
	}
	for key, value := range dockerfile.BuildArgs {
		if !templateSecretTargetPattern.MatchString(key) {
			add("dockerfile.buildArgs", "key", fmt.Sprintf("build arg %q must match [A-Za-z_][A-Za-z0-9_]* and be at most 128 characters", key))
		}
		if len(value) > 8192 {
			add("dockerfile.buildArgs", "max_bytes", fmt.Sprintf("build arg %q supports at most 8192 bytes", key))
		}
	}
}
