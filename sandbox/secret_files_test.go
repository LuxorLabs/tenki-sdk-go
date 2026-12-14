package sandbox

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

var secretFileRoots = []string{"/home/tenki/", "/home/sandbox/", "/workspace/", "/app/"}

func rawSecretFile(path string) *RuntimeSecretFile {
	return &RuntimeSecretFile{Path: path, Format: &RuntimeSecretFileRaw{Raw: &RuntimeSecretReference{Name: "TOKEN"}}}
}

func secretFileTail() *rapid.Generator[string] {
	segment := rapid.StringMatching(`[A-Za-z0-9_-][A-Za-z0-9._-]{0,11}`)
	return rapid.Custom(func(t *rapid.T) string {
		return strings.Join(rapid.SliceOfN(segment, 1, 4).Draw(t, "segments"), "/")
	})
}

func Test_validateSecretFiles(t *testing.T) {
	for _, tt := range loadParityVectors(t).SecretFilePaths {
		t.Run(tt.Name, func(t *testing.T) {
			got := validateSecretFiles([]*RuntimeSecretFile{rawSecretFile(tt.Path)}, 0)

			if got != tt.Valid {
				t.Fatalf("validateSecretFiles(%q) = %v, want %v", tt.Path, got, tt.Valid)
			}
		})
	}
}

func Test_validateSecretFiles_Properties(t *testing.T) {
	t.Run("When_path_is_a_root_and_safe_segments_then_should_accept", rapid.MakeCheck(func(t *rapid.T) {
		path := rapid.SampledFrom(secretFileRoots).Draw(t, "root") + secretFileTail().Draw(t, "tail")

		if !validateSecretFiles([]*RuntimeSecretFile{rawSecretFile(path)}, 0) {
			t.Fatalf("safe path %q rejected", path)
		}
	}))
	t.Run("When_path_has_any_control_character_then_should_reject", rapid.MakeCheck(func(t *rapid.T) {
		path := rapid.SampledFrom(secretFileRoots).Draw(t, "root") + secretFileTail().Draw(t, "tail")
		at := rapid.IntRange(0, len(path)).Draw(t, "at")
		control := string(rune(rapid.IntRange(0, 0x1f).Draw(t, "control")))
		path = path[:at] + control + path[at:]

		if validateSecretFiles([]*RuntimeSecretFile{rawSecretFile(path)}, 0) {
			t.Fatalf("path %q with control character %q accepted", path, control)
		}
	}))
	t.Run("When_both_guest_homes_name_the_same_file_then_should_reject", rapid.MakeCheck(func(t *rapid.T) {
		tail := secretFileTail().Draw(t, "tail")
		files := []*RuntimeSecretFile{rawSecretFile("/home/tenki/" + tail), rawSecretFile("/home/sandbox/" + tail)}

		if validateSecretFiles(files, 0) {
			t.Fatalf("alias-equivalent paths for %q accepted", tail)
		}
	}))
}

type secretFileNamesResult struct {
	names []string
	ok    bool
}

func Test_SecretFileNames(t *testing.T) {
	for _, tt := range loadParityVectors(t).SecretFileNames {
		t.Run(tt.Name, func(t *testing.T) {
			names, ok := SecretFileNames(tt.Content)

			want := secretFileNamesResult{names: tt.Names, ok: tt.Names != nil}
			if got := (secretFileNamesResult{names: names, ok: ok}); !reflect.DeepEqual(got, want) {
				t.Fatalf("SecretFileNames(%q) = %+v, want %+v", tt.Content, got, want)
			}
		})
	}
}

func secretFileName() *rapid.Generator[string] {
	return rapid.StringMatching(`[A-Za-z_][A-Za-z0-9_-]{0,15}`)
}

func secretFileContent(t *rapid.T, names []string, marker string) string {
	var b strings.Builder
	for i, name := range names {
		b.WriteString(rapid.SampledFrom([]string{" ", ",", "=", ";", "\n", "\t", "\r\n"}).Draw(t, "separator"))
		b.WriteString(marker + name)
		if i == len(names)-1 {
			b.WriteString(rapid.SampledFrom([]string{"", ".json", " ", "\n"}).Draw(t, "suffix"))
		}
	}
	return b.String()
}

func Test_SecretFileNames_Properties(t *testing.T) {
	t.Run("When_markers_name_secrets_then_should_find_each_once_in_first_seen_order", rapid.MakeCheck(func(t *rapid.T) {
		names := rapid.SliceOfN(secretFileName(), 0, 10).Draw(t, "names")
		content := secretFileContent(t, names, "secrets://")

		got, ok := SecretFileNames(content)

		want := []string{}
		for _, name := range names {
			if !slices.Contains(want, name) {
				want = append(want, name)
			}
		}
		if !ok || !reflect.DeepEqual(got, want) {
			t.Fatalf("SecretFileNames(%q) = %q, %v, want %q, true", content, got, ok, want)
		}
	}))
	t.Run("When_every_marker_is_escaped_then_should_find_no_names", rapid.MakeCheck(func(t *rapid.T) {
		content := secretFileContent(t, rapid.SliceOfN(secretFileName(), 0, 10).Draw(t, "names"), `\secrets://`)

		got, ok := SecretFileNames(content)

		if !ok || len(got) != 0 {
			t.Fatalf("SecretFileNames(%q) = %q, %v, want no names", content, got, ok)
		}
	}))
	t.Run("When_content_names_more_than_64_secrets_then_should_reject", rapid.MakeCheck(func(t *rapid.T) {
		names := rapid.SliceOfNDistinct(secretFileName(), 0, 80, rapid.ID[string]).Draw(t, "names")

		_, ok := SecretFileNames(secretFileContent(t, names, "secrets://"))

		if ok != (len(names) <= 64) {
			t.Fatalf("%d distinct names: ok = %v", len(names), ok)
		}
	}))
	t.Run("When_content_has_a_forbidden_control_character_then_should_reject", rapid.MakeCheck(func(t *rapid.T) {
		content := secretFileContent(t, rapid.SliceOfN(secretFileName(), 0, 5).Draw(t, "names"), "secrets://")
		at := rapid.IntRange(0, len(content)).Draw(t, "at")
		control := string(rune(rapid.SampledFrom([]int{0, 1, 8, 0x0b, 0x0c, 0x0e, 0x1b, 0x1f}).Draw(t, "control")))

		if _, ok := SecretFileNames(content[:at] + control + content[at:]); ok {
			t.Fatalf("content %q with control character %q accepted", content, control)
		}
	}))
}

func Fuzz_SecretFileNames(f *testing.F) {
	f.Add("")
	f.Add("TOKEN=secrets://TOKEN")
	f.Add(`a=secrets://A,\secrets://B,secrets://A`)
	f.Add("secrets://1BAD")
	f.Add("secrets://")
	f.Add("secrets://A\x01")
	f.Add("secrets://A\xff")
	var many strings.Builder
	for i := range 65 {
		fmt.Fprintf(&many, "secrets://N%d ", i)
	}
	f.Add(many.String())
	f.Fuzz(func(t *testing.T, content string) {
		names, ok := SecretFileNames(content)

		if !ok {
			if names != nil {
				t.Fatalf("rejected content returned names %q", names)
			}
			return
		}
		if len(names) > 64 {
			t.Fatalf("accepted %d names, more than 64", len(names))
		}
		for i, name := range names {
			if !templateSecretNamePattern.MatchString(name) {
				t.Fatalf("accepted invalid name %q", name)
			}
			if slices.Contains(names[:i], name) {
				t.Fatalf("name %q returned twice", name)
			}
			if !strings.Contains(content, "secrets://"+name) {
				t.Fatalf("name %q has no marker in %q", name, content)
			}
		}
	})
}
