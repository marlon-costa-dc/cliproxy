package auth_test

import (
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	_ "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator/builtin"
)

func TestRouteProtocolsKeepsDeclaredProtocols(t *testing.T) {
	route := registry.RegisteredRouteSnapshot{
		RouteChannel: "codex",
		Model:        &registry.ModelInfo{ID: "m", Protocols: []string{"openai_responses"}},
	}
	if got := coreauth.RouteProtocols(route); !slices.Equal(got, []string{"openai_responses"}) {
		t.Fatalf("declared protocols were replaced: %v", got)
	}
}

func TestRouteProtocolsDeriveFromTheChannelTranslators(t *testing.T) {
	for _, channel := range []string{"codex", "antigravity", "claude"} {
		route := registry.RegisteredRouteSnapshot{RouteChannel: channel, Model: &registry.ModelInfo{ID: "m"}}
		got := coreauth.RouteProtocols(route)
		if len(got) == 0 {
			t.Fatalf("%s route without declared protocols serves none: it is dropped from routing", channel)
		}
		// The inventory consumer refuses protocols that are not unique and sorted.
		if !slices.IsSorted(got) || len(slices.Compact(slices.Clone(got))) != len(got) {
			t.Fatalf("%s route protocols are not unique and sorted: %v", channel, got)
		}
		if channel == "claude" && !slices.Contains(got, "anthropic_messages") {
			t.Fatalf("claude route lost its native protocol: %v", got)
		}
	}
}

func TestRouteProtocolsServeNothingForAnUntranslatableChannel(t *testing.T) {
	route := registry.RegisteredRouteSnapshot{RouteChannel: "no-such-channel", Model: &registry.ModelInfo{ID: "m"}}
	if got := coreauth.RouteProtocols(route); len(got) != 0 {
		t.Fatalf("a channel without translators claimed protocols: %v", got)
	}
}
