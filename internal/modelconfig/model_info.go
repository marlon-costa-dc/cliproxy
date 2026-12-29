package modelconfig

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/modelcatalog/metadata"
)

// ResolveModelInfo returns a private capability snapshot for a configured model.
// Static capabilities come from the suffix-free upstream name, while explicit
// configuration takes precedence.
//
// Capability absence is only authoritative when it is actually known. A model the
// bundled catalog does not carry, configured without an explicit thinking block,
// has *unknown* reasoning capability — not a proven absent one. Such a snapshot is
// marked user-defined so downstream thinking application forwards the caller's
// configuration and lets the upstream service validate it, instead of stripping
// generationConfig.thinkingConfig as it would for a catalog model documented to
// have no reasoning support. Without this distinction every model newer than the
// embedded catalog silently loses reasoning: the upstream still bills thinking
// tokens while returning no thought parts, because includeThoughts never arrives.
func ResolveModelInfo(name, modelType string, support *registry.ThinkingSupport) *registry.ModelInfo {
	trimmedName := strings.TrimSpace(name)
	baseName := strings.TrimSpace(thinking.ParseSuffix(trimmedName).ModelName)
	modelType = strings.TrimSpace(modelType)
	info := registry.LookupStaticModelInfo(baseName)
	// Claude API keys may qualify a native model with the Anthropic namespace.
	// Prefer an exact catalog entry and keep the configured upstream ID below.
	if info == nil && strings.EqualFold(modelType, "claude") {
		if nativeID, ok := strings.CutPrefix(strings.ToLower(baseName), "anthropic/"); ok && strings.HasPrefix(nativeID, "claude-") {
			info = registry.LookupStaticModelInfoByChannel(nativeID, "claude")
		}
	}
	catalogKnown := info != nil
	if info == nil {
		info = &registry.ModelInfo{}
	}
	info.ID = trimmedName
	info.Type = modelType
	// An endpoint belongs to its provider even when several providers use the same model ID.
	route := registry.LookupStaticModelInfoByChannel(baseName, info.Type)
	info.SupportsDecisions = route != nil && route.SupportsDecisions
	info.SupportConfigurationUpdate = route != nil && route.SupportConfigurationUpdate
	if support != nil {
		normalized := metadata.NormalizeThinkingSupport(support)
		// Configured levels replace the catalog entry, but the way a known model
		// turns thinking off is an upstream API fact, not a level choice.
		if normalized.DisableType == "" && info.Thinking != nil {
			normalized.DisableType = info.Thinking.DisableType
		}
		info.Thinking = normalized
	}
	info.UserDefined = !catalogKnown && support == nil
	return info
}
