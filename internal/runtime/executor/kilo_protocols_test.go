package executor

import (
	"context"
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/modelrouting"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestKiloStaticModelsDeclareOpenAIChatProtocol(t *testing.T) {
	models := registry.GetKiloModels()
	if len(models) == 0 {
		t.Fatal("kilo static models are empty")
	}
	for _, model := range models {
		if !slices.Contains(model.Protocols, modelrouting.ProtocolOpenAIChat) {
			t.Fatalf("static kilo model %q protocols = %v, want %q", model.ID, model.Protocols, modelrouting.ProtocolOpenAIChat)
		}
	}
}

func TestKiloDynamicModelsDeclareOpenAIChatProtocol(t *testing.T) {
	model := kiloModelInfo("upstage/solar-mini-4-5-free", "Solar Mini 4.5 (free)", 524288, 1756238927)
	if !slices.Contains(model.Protocols, modelrouting.ProtocolOpenAIChat) {
		t.Fatalf("dynamic kilo model %q protocols = %v, want %q", model.ID, model.Protocols, modelrouting.ProtocolOpenAIChat)
	}
}

func TestFetchKiloModelsWithoutCredentialReturnsProtocolModels(t *testing.T) {
	models := FetchKiloModels(context.Background(), &cliproxyauth.Auth{}, nil)
	if len(models) == 0 {
		t.Fatal("FetchKiloModels returned no static models")
	}
	for _, model := range models {
		if !slices.Contains(model.Protocols, modelrouting.ProtocolOpenAIChat) {
			t.Fatalf("model %q protocols = %v, want %q", model.ID, model.Protocols, modelrouting.ProtocolOpenAIChat)
		}
	}
}
