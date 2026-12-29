package management

import (
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestRoutingInventoryCredentialReportsAuthIndex(t *testing.T) {
	t.Parallel()

	auth := &coreauth.Auth{
		ID:       "opencode-go:fixture-account",
		Provider: "opencode-go",
		Status:   coreauth.StatusActive,
	}
	route := registry.RegisteredRouteSnapshot{
		RouteChannel:   "opencode-go",
		RuntimeModelID: "gpt-6-luna",
	}
	credential := routingInventoryCredential(route, auth, "opencode-go", time.Now())
	if credential.AuthIndex == "" {
		t.Fatal("inventory credential auth_index is empty")
	}
	if credential.AuthIndex != auth.EnsureIndex() {
		t.Fatalf("inventory credential auth_index = %q, want %q", credential.AuthIndex, auth.EnsureIndex())
	}
}
