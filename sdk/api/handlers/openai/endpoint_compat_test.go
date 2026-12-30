package openai

import (
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
)

func TestResolveEndpointOverride_StripsThinkingSuffix(t *testing.T) {
	const clientID = "test-endpoint-compat-suffix"
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(clientID, "github-copilot", []*registry.ModelInfo{
		{
			ID:        "test-gemini-chat-only",
			Protocols: []string{endpointProtocol(openAIChatEndpoint)},
		},
	})
	t.Cleanup(func() {
		reg.UnregisterClient(clientID)
	})

	override, ok := resolveEndpointOverride("test-gemini-chat-only(high)", openAIResponsesEndpoint)
	if !ok {
		t.Fatalf("expected endpoint override to be resolved")
	}
	if override != openAIChatEndpoint {
		t.Fatalf("override endpoint = %q, want %q", override, openAIChatEndpoint)
	}
}

func TestResolveEndpointOverride_UsesEveryActiveProviderProtocol(t *testing.T) {
	const chatClientID = "test-endpoint-compat-chat-provider"
	const responsesClientID = "test-endpoint-compat-responses-provider"
	const modelID = "test-subq-savant-1.5"
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(chatClientID, "openai-compatibility", []*registry.ModelInfo{
		{
			ID:        modelID,
			Protocols: []string{endpointProtocol(openAIChatEndpoint)},
		},
	})
	// A second provider exposing the same model ID must not hide the chat
	// protocol declared by the first one, even when its registration comes last.
	reg.RegisterClient(responsesClientID, "opencode", []*registry.ModelInfo{
		{
			ID:        modelID,
			Protocols: []string{endpointProtocol(openAIResponsesEndpoint)},
		},
	})
	t.Cleanup(func() {
		reg.UnregisterClient(chatClientID)
		reg.UnregisterClient(responsesClientID)
	})

	protocols, found := reg.GetModelProtocols(modelID)
	if !found {
		t.Fatalf("GetModelProtocols(%q) reported model as absent", modelID)
	}
	if !slices.Contains(protocols, endpointProtocol(openAIChatEndpoint)) || !slices.Contains(protocols, endpointProtocol(openAIResponsesEndpoint)) {
		t.Fatalf("protocols = %v, want both %q and %q", protocols, endpointProtocol(openAIChatEndpoint), endpointProtocol(openAIResponsesEndpoint))
	}
	if override, ok := resolveEndpointOverride(modelID, openAIChatEndpoint); ok {
		t.Fatalf("chat endpoint was overridden to %q although an active provider declares chat", override)
	}
	if override, ok := resolveEndpointOverride(modelID, openAIResponsesEndpoint); ok {
		t.Fatalf("responses endpoint was overridden to %q although an active provider declares responses", override)
	}
}

func TestResolveEndpointOverride_RegisteredModelWithoutProtocolsDoesNotFallbackToBase(t *testing.T) {
	const clientID = "test-endpoint-compat-empty-protocols"
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(clientID, "openai-compatibility", []*registry.ModelInfo{
		{
			ID:        "test-empty-protocols",
			Protocols: []string{endpointProtocol(openAIResponsesEndpoint)},
		},
		{
			ID: "test-empty-protocols(high)",
		},
	})
	t.Cleanup(func() {
		reg.UnregisterClient(clientID)
	})

	protocols, found := reg.GetModelProtocols("test-empty-protocols(high)")
	if !found {
		t.Fatalf("GetModelProtocols reported exact model as absent")
	}
	if len(protocols) != 0 {
		t.Fatalf("protocols = %v, want empty", protocols)
	}
	if override, ok := resolveEndpointOverride("test-empty-protocols(high)", openAIChatEndpoint); ok {
		t.Fatalf("exact registration without protocols was overridden to %q via the base model", override)
	}
	if override, ok := resolveEndpointOverride("test-empty-protocols", openAIChatEndpoint); !ok || override != openAIResponsesEndpoint {
		t.Fatalf("base model override = (%q, %t), want (%q, true)", override, ok, openAIResponsesEndpoint)
	}
}
