package cliproxy

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/modelrouting"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestRoutingPublicationPreservesAccountConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	initial := []byte("# existing account setup\nport: 8317\napi-keys:\n  - existing-client-key\n")
	if err := os.WriteFile(path, initial, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := internalconfig.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	svc := &Service{cfg: cfg, configPath: path, coreManager: coreauth.NewManager(nil, nil, coreauth.NoopHook{})}
	projection := &modelrouting.Config{
		SchemaVersion: modelrouting.SchemaVersion, Generation: 1, SnapshotDigest: modelrouting.ConfigDigest([]byte("snapshot")),
		Aliases: []modelrouting.Alias{}, DirectModels: []modelrouting.DirectModel{},
		FailurePolicy: modelrouting.FailurePolicy{Mode: "classified_candidate_failover", CredentialAcquisitionTimeoutSeconds: 120, AutomaticFailover: true, PreserveFirstError: true, TerminateOwnedRequestOnCancel: true, FailoverRules: []modelrouting.FailoverRule{{RuleID: "capacity", HTTPStatuses: []int{429}, ErrorCodes: []string{"rate_limit"}, FailureKinds: []modelrouting.FailureKind{modelrouting.FailureKindCredential}}}},
	}
	projection.ProjectionDigest, err = modelrouting.ProjectionDigest(projection)
	if err != nil {
		t.Fatal(err)
	}
	body, err := modelrouting.RoutingYAML(projection)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err = svc.PublishRouting(ctx, append([]byte("api-keys: [replacement]\n"), body...), nil); !errors.Is(err, modelrouting.ErrInvalidPublication) {
		t.Fatalf("mixed payload error = %v", err)
	}
	receipt, err := svc.PublishRouting(ctx, body, nil)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(saved, []byte("existing-client-key")) || !bytes.Contains(saved, []byte("# existing account setup")) {
		t.Fatal("publication lost the accounts or their comments")
	}
	if receipt.Active.ConfigDigest != modelrouting.ConfigDigest(body) {
		t.Fatal("receipt does not bind the active routing resource")
	}
	if _, err := svc.PublishRouting(ctx, body, nil); !errors.Is(err, modelrouting.ErrCASConflict) {
		t.Fatalf("duplicate bootstrap error = %v", err)
	}
	projection.Generation++
	projection.ProjectionDigest, err = modelrouting.ProjectionDigest(projection)
	if err != nil {
		t.Fatal(err)
	}
	nextBody, err := modelrouting.RoutingYAML(projection)
	if err != nil {
		t.Fatal(err)
	}
	projection.SnapshotDigest = modelrouting.ConfigDigest([]byte("competing snapshot"))
	projection.ProjectionDigest, err = modelrouting.ProjectionDigest(projection)
	if err != nil {
		t.Fatal(err)
	}
	competingBody, err := modelrouting.RoutingYAML(projection)
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for _, candidate := range [][]byte{nextBody, competingBody} {
		go func() {
			_, publishErr := svc.PublishRouting(ctx, candidate, &receipt.Active)
			results <- publishErr
		}()
	}
	passed, conflicts := 0, 0
	for range 2 {
		switch publishErr := <-results; {
		case publishErr == nil:
			passed++
		case errors.Is(publishErr, modelrouting.ErrCASConflict):
			conflicts++
		default:
			t.Fatalf("unexpected concurrent result: %v", publishErr)
		}
	}
	if passed != 1 || conflicts != 1 {
		t.Fatalf("concurrent CAS passed=%d conflicts=%d", passed, conflicts)
	}
	active := svc.RoutingState()
	if active.Identity == nil || active.Identity.Generation != 2 {
		t.Fatal("runtime does not attest to the winning generation")
	}

	inventory, err := svc.RoutingInventory()
	if err != nil || inventory.Active == nil || *inventory.Active != *active.Identity {
		t.Fatalf("inventory did not attest the winner: %v", err)
	}
	restarted := &Service{configPath: path, coreManager: coreauth.NewManager(nil, nil, coreauth.NoopHook{})}
	persisted, err := internalconfig.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = restarted.initializeRoutingPublication(persisted.ModelRouting); err != nil {
		t.Fatal(err)
	}
	restored := restarted.RoutingState()
	if restored.Identity == nil || *restored.Identity != *active.Identity {
		t.Fatal("disk and live identities differ after restart")
	}

}

// A restart whose persisted generation no longer validates against the live
// runtime (its route's credentials or executor are gone) starts without a generation, and the publisher replaces it from that
// persisted identity.
func TestRestartWithStaleGenerationServesAndAcceptsReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	staleRoute := modelrouting.RouteKey{ModelKey: modelrouting.ModelKey{CatalogProviderID: "openai", CanonicalModelID: "gpt-test"}, RouteChannel: "codex"}
	stale := &modelrouting.Config{
		SchemaVersion: modelrouting.SchemaVersion, Generation: 7, SnapshotDigest: modelrouting.ConfigDigest([]byte("stale")),
		Aliases: []modelrouting.Alias{},
		DirectModels: []modelrouting.DirectModel{{
			ModelKey: modelrouting.ModelKey{CatalogProviderID: "openai", CanonicalModelID: "gpt-test"}, DisplayName: "gpt-test", Active: true, Variants: []modelrouting.Variant{},
			Routes: []modelrouting.DirectRoute{{
				RouteKey: staleRoute, CatalogRouteProviderID: "codex", CatalogRouteModelID: "gpt-test",
				RuntimeModelID: "gpt-test", RouteSelector: modelrouting.SelectorForRoute(staleRoute, "gpt-test"),
				QuotaDomains:   []string{"codex-quota"},
				CredentialRefs: []modelrouting.CredentialRef{{ID: coreauth.CredentialReferenceID("expired"), Kind: "oauth"}},
				Protocols:      []string{"openai_chat"}, Restrictions: []modelrouting.Restriction{},
				Health:     modelrouting.Health{Status: "healthy", Selectable: true, ObservedAt: "2026-12-03T10:00:00Z"},
				Selectable: true, SelectionReason: "eligible",
			}},
		}},
		FailurePolicy: modelrouting.FailurePolicy{Mode: "classified_candidate_failover", CredentialAcquisitionTimeoutSeconds: 120, AutomaticFailover: true, PreserveFirstError: true, TerminateOwnedRequestOnCancel: true, FailoverRules: []modelrouting.FailoverRule{{RuleID: "capacity", HTTPStatuses: []int{429}, ErrorCodes: []string{"rate_limit"}, FailureKinds: []modelrouting.FailureKind{modelrouting.FailureKindCredential}}}},
	}
	var err error
	stale.ProjectionDigest, err = modelrouting.ProjectionDigest(stale)
	if err != nil {
		t.Fatal(err)
	}
	staleBody, err := modelrouting.RoutingYAML(stale)
	if err != nil {
		t.Fatal(err)
	}
	// The digest binds the persisted form, so it is taken from what a reload decodes.
	if err = os.WriteFile(path, append([]byte("port: 8317\n"), staleBody...), 0600); err != nil {
		t.Fatal(err)
	}
	reloaded, err := internalconfig.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	stale = reloaded.ModelRouting
	stale.ProjectionDigest, err = modelrouting.ProjectionDigest(stale)
	if err != nil {
		t.Fatal(err)
	}
	staleBody, err = modelrouting.RoutingYAML(stale)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, append([]byte("port: 8317\n"), staleBody...), 0600); err != nil {
		t.Fatal(err)
	}
	persisted, err := internalconfig.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	svc := &Service{cfg: persisted, configPath: path, coreManager: coreauth.NewManager(nil, nil, coreauth.NoopHook{})}
	if err = svc.initializeRoutingPublication(persisted.ModelRouting); err != nil {
		t.Fatalf("stale generation stopped the service: %v", err)
	}
	if svc.RoutingState().Identity != nil {
		t.Fatal("a generation that does not validate against live credentials was activated")
	}
	if _, err = svc.RoutingInventory(); err != nil {
		t.Fatalf("inventory without a generation: %v", err)
	}
	staleIdentity, err := routingIdentity(persisted.ModelRouting)
	if err != nil {
		t.Fatal(err)
	}
	// The routing resource serves the refused generation as the publication
	// base, so a publisher reads the ETag it must send as its precondition.
	if base := svc.RoutingBase(); base.Identity == nil || *base.Identity != staleIdentity || base.Projection == nil {
		t.Fatal("the refused generation is not served as the publication base")
	}

	replacement := &modelrouting.Config{
		SchemaVersion: modelrouting.SchemaVersion, Generation: 8, SnapshotDigest: modelrouting.ConfigDigest([]byte("live")),
		Aliases: []modelrouting.Alias{}, DirectModels: []modelrouting.DirectModel{}, FailurePolicy: stale.FailurePolicy,
	}
	replacement.ProjectionDigest, err = modelrouting.ProjectionDigest(replacement)
	if err != nil {
		t.Fatal(err)
	}
	body, err := modelrouting.RoutingYAML(replacement)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err = svc.PublishRouting(ctx, body, nil); !errors.Is(err, modelrouting.ErrCASConflict) {
		t.Fatalf("publication that ignores the persisted generation: %v", err)
	}
	receipt, err := svc.PublishRouting(ctx, body, &staleIdentity)
	if err != nil {
		t.Fatalf("replacement of the stale generation: %v", err)
	}
	if receipt.PreviousActive == nil || *receipt.PreviousActive != staleIdentity || svc.RoutingState().Identity.Generation != 8 {
		t.Fatal("replacement does not bind to the persisted generation")
	}
}
