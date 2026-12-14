package management

import (
	"slices"
	"testing"

	// The built-in translators register themselves through their package
	// initializers; importing them here lets servableProtocols be observed
	// against the real registry instead of a hand-registered fake.
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
)

func TestServableProtocolsAddsReachableTranslations(t *testing.T) {
	t.Parallel()

	got := servableProtocols([]string{"anthropic_messages"})
	if !slices.Contains(got, "openai_chat") {
		t.Fatalf("servableProtocols(anthropic_messages) = %v, want openai_chat reachable", got)
	}
	if !slices.Contains(got, "anthropic_messages") {
		t.Fatalf("servableProtocols(anthropic_messages) = %v, want the native protocol kept", got)
	}
}

func TestServableProtocolsKeepsUnknownProtocolsSorted(t *testing.T) {
	t.Parallel()

	got := servableProtocols([]string{"vendor_custom", "anthropic_messages"})
	if !slices.Contains(got, "vendor_custom") {
		t.Fatalf("servableProtocols = %v, want the unknown protocol kept", got)
	}
	if !slices.IsSorted(got) {
		t.Fatalf("servableProtocols = %v, want sorted output", got)
	}
}
