package registry

import (
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/modelrouting"
)

func TestGetModelProtocolsUnionsActiveProviders(t *testing.T) {
	reg := GetGlobalRegistry()
	const modelID = "test-model-protocol-union"
	reg.RegisterClient("test-protocol-alpha", "alpha", []*ModelInfo{
		{
			ID: modelID,
			Protocols: []string{
				modelrouting.ProtocolOpenAIChat,
				modelrouting.ProtocolOpenAIChat,
			},
		},
	})
	reg.RegisterClient("test-protocol-beta", "beta", []*ModelInfo{
		{
			ID:        modelID,
			Protocols: []string{modelrouting.ProtocolOpenAIResponses},
		},
	})
	t.Cleanup(func() {
		reg.UnregisterClient("test-protocol-alpha")
		reg.UnregisterClient("test-protocol-beta")
	})

	protocols, found := reg.GetModelProtocols(modelID)
	if !found {
		t.Fatalf("GetModelProtocols(%q) found = false, want true", modelID)
	}
	want := []string{modelrouting.ProtocolOpenAIChat, modelrouting.ProtocolOpenAIResponses}
	if !slices.Equal(protocols, want) {
		t.Fatalf("protocols = %v, want %v", protocols, want)
	}

	reg.SuspendClientModel("test-protocol-alpha", modelID, "test suspension")
	protocols, found = reg.GetModelProtocols(modelID)
	if !found {
		t.Fatalf("GetModelProtocols(%q) found = false after suspension, want true", modelID)
	}
	if !slices.Equal(protocols, []string{modelrouting.ProtocolOpenAIResponses}) {
		t.Fatalf("protocols with alpha suspended = %v, want [%s]", protocols, modelrouting.ProtocolOpenAIResponses)
	}
}

func TestGetModelProtocolsReportsMissingAndFallsBackToGlobalInfo(t *testing.T) {
	reg := GetGlobalRegistry()
	const modelID = "test-model-protocol-fallback"
	if protocols, found := reg.GetModelProtocols("test-model-protocol-absent"); found || len(protocols) != 0 {
		t.Fatalf("GetModelProtocols(absent) = (%v, %t), want (nil, false)", protocols, found)
	}

	reg.RegisterClient("test-protocol-global", "", []*ModelInfo{
		{
			ID:        modelID,
			Protocols: []string{modelrouting.ProtocolOpenAIResponses},
		},
	})
	t.Cleanup(func() {
		reg.UnregisterClient("test-protocol-global")
	})

	protocols, found := reg.GetModelProtocols(modelID)
	if !found {
		t.Fatalf("GetModelProtocols(%q) found = false, want true", modelID)
	}
	if !slices.Equal(protocols, []string{modelrouting.ProtocolOpenAIResponses}) {
		t.Fatalf("protocols = %v, want [%s]", protocols, modelrouting.ProtocolOpenAIResponses)
	}
}
