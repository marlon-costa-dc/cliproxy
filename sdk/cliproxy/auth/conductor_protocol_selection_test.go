package auth

import (
	"context"
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/modelrouting"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestFilterProvidersForRequestProtocol(t *testing.T) {
	reg := registry.GetGlobalRegistry()
	const model = "test-filter-protocol-model"
	const chatProvider = "openai-compatibility"
	const responsesProvider = "opencode"
	reg.RegisterClient("test-filter-chat", chatProvider, []*registry.ModelInfo{
		{ID: model, Protocols: []string{modelrouting.ProtocolOpenAIChat}},
	})
	reg.RegisterClient("test-filter-responses", responsesProvider, []*registry.ModelInfo{
		{ID: model, Protocols: []string{modelrouting.ProtocolOpenAIResponses}},
	})
	t.Cleanup(func() {
		reg.UnregisterClient("test-filter-chat")
		reg.UnregisterClient("test-filter-responses")
	})

	providers := []string{responsesProvider, chatProvider}
	chat := filterProvidersForRequestProtocol(
		providers,
		model+"(high)",
		cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI},
	)
	if !slices.Equal(chat, []string{chatProvider}) {
		t.Fatalf("chat providers = %v, want [%s]", chat, chatProvider)
	}
	responses := filterProvidersForRequestProtocol(
		providers,
		model,
		cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse},
	)
	if !slices.Equal(responses, []string{responsesProvider}) {
		t.Fatalf("responses providers = %v, want [%s]", responses, responsesProvider)
	}

	const undeclaredModel = "test-filter-undeclared-model"
	reg.RegisterClient("test-filter-undeclared-a", "provider-a", []*registry.ModelInfo{{ID: undeclaredModel}})
	reg.RegisterClient("test-filter-undeclared-b", "provider-b", []*registry.ModelInfo{{ID: undeclaredModel}})
	t.Cleanup(func() {
		reg.UnregisterClient("test-filter-undeclared-a")
		reg.UnregisterClient("test-filter-undeclared-b")
	})
	undeclaredProviders := []string{"provider-a", "provider-b"}
	got := filterProvidersForRequestProtocol(
		undeclaredProviders,
		undeclaredModel,
		cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI},
	)
	if !slices.Equal(got, undeclaredProviders) {
		t.Fatalf("providers without declared protocol = %v, want %v", got, undeclaredProviders)
	}
}

func TestPickNextMixedLegacyFiltersProvidersByRequestProtocol(t *testing.T) {
	ctx := context.Background()
	reg := registry.GetGlobalRegistry()
	const model = "test-protocol-selection-model"
	chatAuth := &Auth{ID: "test-protocol-selection-chat", Provider: "openai-compatibility", Status: StatusActive}
	responsesAuth := &Auth{ID: "test-protocol-selection-responses", Provider: "opencode", Status: StatusActive}
	reg.RegisterClient(chatAuth.ID, chatAuth.Provider, []*registry.ModelInfo{
		{ID: model, Protocols: []string{modelrouting.ProtocolOpenAIChat}},
	})
	reg.RegisterClient(responsesAuth.ID, responsesAuth.Provider, []*registry.ModelInfo{
		{ID: model, Protocols: []string{modelrouting.ProtocolOpenAIResponses}},
	})
	t.Cleanup(func() {
		reg.UnregisterClient(chatAuth.ID)
		reg.UnregisterClient(responsesAuth.ID)
	})

	manager := NewManager(nil, &RoundRobinSelector{}, nil)
	manager.RegisterExecutor(&refreshMockExecutor{id: "openai-compatibility"})
	manager.RegisterExecutor(&refreshMockExecutor{id: "opencode"})
	if _, errReg := manager.Register(ctx, chatAuth); errReg != nil {
		t.Fatalf("register chat auth: %v", errReg)
	}
	if _, errReg := manager.Register(ctx, responsesAuth); errReg != nil {
		t.Fatalf("register responses auth: %v", errReg)
	}

	cases := []struct {
		name      string
		source    sdktranslator.Format
		providers []string
		wantID    string
		wantKey   string
	}{
		{
			name:      "chat request keeps only the chat provider",
			source:    sdktranslator.FormatOpenAI,
			providers: []string{"opencode", "openai-compatibility"},
			wantID:    chatAuth.ID,
			wantKey:   "openai-compatibility",
		},
		{
			name:      "responses request keeps only the responses provider",
			source:    sdktranslator.FormatOpenAIResponse,
			providers: []string{"openai-compatibility", "opencode"},
			wantID:    responsesAuth.ID,
			wantKey:   "opencode",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			selected, exec, providerKey, errPick := manager.pickNextMixedLegacy(
				ctx,
				tc.providers,
				model,
				cliproxyexecutor.Options{SourceFormat: tc.source},
				nil,
			)
			if errPick != nil {
				t.Fatalf("pickNextMixedLegacy(%v) error = %v", tc.providers, errPick)
			}
			if selected == nil || selected.ID != tc.wantID {
				t.Fatalf("pickNextMixedLegacy(%v) auth = %v, want %q", tc.providers, selected, tc.wantID)
			}
			if exec == nil {
				t.Fatalf("pickNextMixedLegacy(%v) executor = nil", tc.providers)
			}
			if providerKey != tc.wantKey {
				t.Fatalf("pickNextMixedLegacy(%v) providerKey = %q, want %q", tc.providers, providerKey, tc.wantKey)
			}
		})
	}
}
