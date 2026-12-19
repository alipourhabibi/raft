package simulation

import (
	"os/exec"
	"strings"
	"testing"
)

// TestNoHostDeps keeps the simulation buildable for the browser (WASM): no
// network, gRPC, env loading or Redis on its import path. Those belong in the
// real adapters (main.go, internal/transport, internal/infrastructure).
func TestNoHostDeps(t *testing.T) {
	out, err := exec.Command("go", "list", "-f", `{{.ImportPath}}: {{join .Imports " "}}`, "-deps", ".").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}

	forbidden := map[string]bool{"os/exec": true, "net": true, "net/http": true, "syscall/js": true}
	forbiddenPrefix := []string{"google.golang.org/grpc", "github.com/joho/godotenv", "github.com/caarlos0/env", "github.com/redis/", "github.com/go-redis/"}

	for line := range strings.Lines(string(out)) {
		pkg, imports, _ := strings.Cut(strings.TrimSpace(line), ": ")
		if forbidden[pkg] {
			t.Errorf("simulation depends on %s", pkg)
		}
		for _, p := range forbiddenPrefix {
			if strings.HasPrefix(pkg, p) {
				t.Errorf("simulation depends on %s", pkg)
			}
		}
		// os itself cannot go: fmt, log and the protobuf runtime import it.
		// Our own code must not.
		if strings.HasPrefix(pkg, "github.com/alipourhabibi/") {
			for imp := range strings.FieldsSeq(imports) {
				if imp == "os" {
					t.Errorf("%s imports os", pkg)
				}
			}
		}
	}
}
