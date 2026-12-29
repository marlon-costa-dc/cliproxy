package management

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/auth/kilo"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// oauthStartResponse builds the v8 login start shape shared with the built-in
// providers: url and state, plus flow, user_code and expires_in for device flows.
// A v8 targeted relogin binds its credential target to the session state.
func oauthStartResponse(c *gin.Context, state, authURL, flow, userCode string, expiresIn int) gin.H {
	response := gin.H{"status": "ok", "url": authURL, "state": state}
	if flow != "" {
		response["flow"] = flow
	}
	if userCode = strings.TrimSpace(userCode); userCode != "" {
		response["user_code"] = userCode
		response["verification_uri"] = authURL
	}
	if expiresIn > 0 {
		response["expires_in"] = expiresIn
	}
	bindOAuthSessionTarget(c, state, response)
	return response
}

// oauthPollContext stops a background login poll when its session is cancelled
// or completed elsewhere.
func oauthPollContext(parent context.Context, state, provider string) (context.Context, context.CancelFunc) {
	pollCtx, cancel := context.WithCancel(parent)
	go watchOAuthSessionCancel(pollCtx, cancel, state, provider)
	return pollCtx, cancel
}

func (h *Handler) RequestKiloToken(c *gin.Context) {
	ctx := context.Background()

	fmt.Println("Initializing Kilo authentication...")

	state := fmt.Sprintf("kil-%d", time.Now().UnixNano())
	kilocodeAuth := kilo.NewKiloAuth()

	resp, err := kilocodeAuth.InitiateDeviceFlow(ctx)
	if err != nil {
		log.Errorf("Failed to initiate device flow: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to initiate device flow"})
		return
	}

	RegisterOAuthSession(state, "kilo")
	response := oauthStartResponse(c, state, resp.VerificationURL, "device", resp.Code, resp.ExpiresIn)

	go func() {
		fmt.Printf("Please visit %s and enter code: %s\n", resp.VerificationURL, resp.Code)

		pollCtx, cancelPoll := oauthPollContext(ctx, state, "kilo")
		defer cancelPoll()
		status, err := kilocodeAuth.PollForToken(pollCtx, resp.Code)
		if err != nil {
			SetOAuthSessionError(state, "Authentication failed")
			fmt.Printf("Authentication failed: %v\n", err)
			return
		}

		profile, err := kilocodeAuth.GetProfile(ctx, status.Token)
		if err != nil {
			log.Warnf("Failed to fetch profile: %v", err)
			profile = &kilo.Profile{Email: status.UserEmail}
		}

		var orgID string
		if len(profile.Orgs) > 0 {
			orgID = profile.Orgs[0].ID
		}

		defaults, err := kilocodeAuth.GetDefaults(ctx, status.Token, orgID)
		if err != nil {
			defaults = &kilo.Defaults{}
		}

		ts := &kilo.KiloTokenStorage{
			Token:          status.Token,
			OrganizationID: orgID,
			Model:          defaults.Model,
			Email:          status.UserEmail,
			Type:           "kilo",
		}

		fileName := kilo.CredentialFileName(status.UserEmail)
		record := &coreauth.Auth{
			ID:       fileName,
			Provider: "kilo",
			FileName: fileName,
			Storage:  ts,
			Metadata: map[string]any{
				"email":           status.UserEmail,
				"organization_id": orgID,
				"model":           defaults.Model,
			},
		}

		savedPath, errSave := h.saveOAuthTokenRecord(ctx, state, "kilo", record)
		if errors.Is(errSave, errOAuthSessionNotPending) {
			return
		}
		if errSave != nil {
			log.Errorf("Failed to save authentication tokens: %v", errSave)
			SetOAuthSessionError(state, "Failed to save authentication tokens")
			return
		}

		fmt.Printf("Authentication successful! Token saved to %s\n", savedPath)
		CompleteOAuthSession(state)
		CompleteOAuthSessionsByProvider("kilo")
	}()

	c.JSON(http.StatusOK, response)
}

func (h *Handler) saveOAuthTokenRecord(ctx context.Context, state, provider string, record *coreauth.Auth) (string, error) {
	if errBegin := beginOAuthSessionSave(state, provider); errBegin != nil {
		return "", errBegin
	}
	return h.saveTokenRecord(ctx, record)
}
