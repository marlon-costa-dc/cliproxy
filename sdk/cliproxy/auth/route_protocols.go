package auth

import (
	"slices"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// routeRequestFormats are the client request formats model routing serves.
var routeRequestFormats = []sdktranslator.Format{
	sdktranslator.FormatOpenAI,
	sdktranslator.FormatOpenAIResponse,
	sdktranslator.FormatClaude,
}

// RouteProtocols returns the request protocols a registered route executes.
//
// A model that declares its protocols keeps them. Otherwise the route's
// channel executes every request format it speaks natively or has a request
// and response translator for, the same pipeline that serves the request, so
// a channel whose catalog carries no protocols (codex, antigravity) is still a
// routing candidate instead of being dropped from the inventory.
func RouteProtocols(route registry.RegisteredRouteSnapshot) []string {
	if declared := route.RoutingProtocols(); len(declared) > 0 {
		return declared
	}
	if route.Model == nil {
		return nil
	}
	if route.RouteChannel == "devin" {
		// The devin channel publishes a catalog of upstream source models; the
		// source rows are catalog facts, not routing routes. Its aliases carry
		// their declared protocols and are handled above.
		return nil
	}
	target := sdktranslator.FromString(route.RouteChannel)
	protocols := make([]string, 0, len(routeRequestFormats))
	for _, source := range routeRequestFormats {
		protocol, _ := routingProtocol(source)
		if source == target || (sdktranslator.HasRequestTransformerByFormatName(source, target) &&
			sdktranslator.HasResponseTransformerByFormatName(source, target)) {
			protocols = append(protocols, protocol)
		}
	}
	// The inventory contract carries protocols unique and sorted, as the
	// declared ones are; the derivation order is the formats' order.
	slices.Sort(protocols)
	return slices.Compact(protocols)
}
