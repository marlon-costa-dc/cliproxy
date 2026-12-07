package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/modelrouting"
)

// refusingPublisher refuses every publication with one wrapped cause.
type refusingPublisher struct{ err error }

func (refusingPublisher) RoutingState() modelrouting.ActiveStateV2 {
	return modelrouting.ActiveStateV2{}
}
func (refusingPublisher) RoutingBase() modelrouting.ActiveStateV2 {
	return modelrouting.ActiveStateV2{}
}
func (refusingPublisher) RoutingInventory() (modelrouting.Inventory, error) {
	return modelrouting.Inventory{}, nil
}
func (p refusingPublisher) PublishRouting(context.Context, []byte, *modelrouting.ActiveIdentityV2) (modelrouting.ActivationReceiptV2, error) {
	return modelrouting.ActivationReceiptV2{}, p.err
}

func TestRoutingPublicationRefusalNamesItsCause(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"invalid", fmt.Errorf("%w: route r1 has no live credential", modelrouting.ErrInvalidPublication), http.StatusUnprocessableEntity, "invalid_publication"},
		{"conflict", fmt.Errorf("%w: expected generation 3, got 4", modelrouting.ErrCASConflict), http.StatusPreconditionFailed, "cas_conflict"},
		{"failure", fmt.Errorf("disk full"), http.StatusInternalServerError, "publication_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte("port: 8317\nremote-management: {secret-key: test-password}\n"), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			h := management.NewHandler(cfg, path, nil)
			h.SetLocalPassword("test-password")
			s := &Server{cfg: cfg, engine: gin.New(), mgmt: h}
			s.managementRoutesEnabled.Store(true)
			s.registerRoutingManagement(refusingPublisher{err: tc.err})

			req := httptest.NewRequest(http.MethodPut, "/v8dc/management/routing/config.yaml", strings.NewReader("model-routing: {}\n"))
			req.RemoteAddr = "127.0.0.1:1234"
			req.Header.Set("Authorization", "Bearer test-password")
			req.Header.Set("If-None-Match", "*")
			recorder := httptest.NewRecorder()
			s.engine.ServeHTTP(recorder, req)

			if recorder.Code != tc.status {
				t.Fatalf("status = %d, want %d: %s", recorder.Code, tc.status, recorder.Body.String())
			}
			var body struct {
				Error  string `json:"error"`
				Detail string `json:"detail"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Error != tc.code || body.Detail != tc.err.Error() {
				t.Fatalf("body = %+v, want code %q and detail %q", body, tc.code, tc.err.Error())
			}
		})
	}
}
