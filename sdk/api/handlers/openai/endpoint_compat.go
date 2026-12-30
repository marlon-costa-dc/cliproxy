package openai

import (
	"github.com/router-for-me/CLIProxyAPI/v8/internal/modelrouting"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
)

const (
	openAIChatEndpoint      = "/chat/completions"
	openAIResponsesEndpoint = "/responses"
)

func resolveEndpointOverride(modelName, requestedEndpoint string) (string, bool) {
	if modelName == "" {
		return "", false
	}
	protocols := registeredModelProtocols(modelName)
	if len(protocols) == 0 {
		return "", false
	}
	if endpointListContains(protocols, endpointProtocol(requestedEndpoint)) {
		return "", false
	}
	if requestedEndpoint == openAIChatEndpoint && endpointListContains(protocols, modelrouting.ProtocolOpenAIResponses) {
		return openAIResponsesEndpoint, true
	}
	if requestedEndpoint == openAIResponsesEndpoint && endpointListContains(protocols, modelrouting.ProtocolOpenAIChat) {
		return openAIChatEndpoint, true
	}
	return "", false
}

// registeredModelProtocols returns every protocol any active registration for
// the model declares. A same-named model from another provider must not
// override the endpoint when the requested protocol is available.
func registeredModelProtocols(modelName string) []string {
	global := registry.GetGlobalRegistry()
	protocols, found := global.GetModelProtocols(modelName)
	if found {
		return protocols
	}
	baseModel := thinking.ParseSuffix(modelName).ModelName
	if baseModel != "" && baseModel != modelName {
		protocols, _ = global.GetModelProtocols(baseModel)
		return protocols
	}
	return nil
}

func endpointListContains(items []string, value string) bool {
	for _, item := range items {
		if item == value {
			return true
		}
	}
	return false
}

func endpointProtocol(endpoint string) string {
	switch endpoint {
	case openAIChatEndpoint:
		return modelrouting.ProtocolOpenAIChat
	case openAIResponsesEndpoint:
		return modelrouting.ProtocolOpenAIResponses
	default:
		return ""
	}
}
