package test

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestTheModuleHasNoDependencyOrToolchainOverrides(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(repoRoot, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		line, _, _ = strings.Cut(line, "//")
		fields := strings.Fields(line)
		if len(fields) > 0 && fields[0] != "module" && fields[0] != "go" {
			t.Errorf("unexpected go.mod directive %q", line)
		}
	}
	if _, err := os.Stat(filepath.Join(repoRoot, "go.sum")); !os.IsNotExist(err) {
		t.Error("expected a standard-library-only module without go.sum")
	}
}

// Inspect every platform's production imports, including files that this
// machine does not build. Tests may wire the packages together.
func TestCorePackagesKeepTheirDependencyDirection(t *testing.T) {
	const module = "github.com/maltemindedal/stash/"
	for _, dir := range []string{"storage", "record", "server"} {
		files, err := filepath.Glob(filepath.Join(repoRoot, "internal", dir, "*.go"))
		if err != nil || len(files) == 0 {
			t.Fatalf("finding files in %s: %v", dir, err)
		}
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatal(err)
			}
			for _, imp := range file.Imports {
				name, err := strconv.Unquote(imp.Path.Value)
				if err != nil {
					t.Fatal(err)
				}
				local, ok := strings.CutPrefix(name, module)
				if !ok {
					continue
				}
				if dir == "storage" || (dir == "record" && local != "internal/protocol") ||
					(dir == "server" && local == "internal/command") {
					t.Errorf("%s must not import %s", path, name)
				}
			}
		}
	}
}
