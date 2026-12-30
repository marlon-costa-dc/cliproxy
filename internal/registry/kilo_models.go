// Package registry provides model definitions for various AI service providers.
package registry

import "github.com/router-for-me/CLIProxyAPI/v8/internal/modelrouting"

// GetKiloModels returns the Kilo model definitions
func GetKiloModels() []*ModelInfo {
	return []*ModelInfo{
		// --- Base Models ---
		{
			ID:                  "kilo/auto",
			Object:              "model",
			Created:             1732752000,
			OwnedBy:             "kilo",
			Type:                "kilo",
			DisplayName:         "Kilo Auto",
			Description:         "Automatic model selection by Kilo",
			ContextLength:       200000,
			MaxCompletionTokens: 64000,
			Protocols:           []string{modelrouting.ProtocolOpenAIChat},
			Thinking:            &ThinkingSupport{Min: 1024, Max: 32000, ZeroAllowed: true, DynamicAllowed: true},
		},
	}
}
