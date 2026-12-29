package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
)

// ModelRouteAvailability reports why selection skips a credential for a model.
type ModelRouteAvailability struct {
	Blocked       bool
	QuotaCooldown bool
	RecoverAt     time.Time
}

// AvailabilityForModel returns the selection availability of auth for model at now.
func AvailabilityForModel(auth *Auth, model string, now time.Time) ModelRouteAvailability {
	blocked, reason, next := isAuthBlockedForModel(auth, model, now)
	return ModelRouteAvailability{Blocked: blocked, QuotaCooldown: blocked && reason == blockReasonCooldown, RecoverAt: next}
}

// CredentialReferenceID returns the stable secret-free identifier used by the
// management inventory and model-routing allowlists.
func CredentialReferenceID(rawID string) string {
	digest := sha256.Sum256([]byte(rawID))
	return "sha256:" + hex.EncodeToString(digest[:])
}

// RoutingQuotaDomain returns the declared quota pool. Providers without a
// finer declaration share their provider pool; distinct pools are never inferred.
func (a *Auth) RoutingQuotaDomain() string {
	if a == nil {
		return ""
	}
	if a.QuotaDomain != "" {
		return a.QuotaDomain
	}
	return a.Provider
}

// ModelQuotaDomain identifies the separate free pool for OpenCode routes.
func (a *Auth) ModelQuotaDomain(model string) string {
	domain := a.RoutingQuotaDomain()
	if a != nil && domain != "" && (a.Provider == "opencode" || a.Provider == "opencode-go") && registry.GetGlobalRegistry().LookupClientModelRoute(a.ID, model).FreeTextQuota {
		return domain + ":free"
	}
	return domain
}

// RoutingCredentialRevision identifies a registration and version without secrets.
func (a *Auth) RoutingCredentialRevision() string {
	return strconv.FormatUint(a.RegistrationEpoch, 10) + ":" + strconv.FormatUint(a.CredentialVersion, 10)
}
