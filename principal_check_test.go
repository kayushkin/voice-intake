package voiceintake

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kayushkin/llm-bridge/servicesettings"
)

// fakePrincipalStore answers GET /principals/{id} like principal-store: 404
// with its JSON error for an id it does not have, Go's plain 404 for any
// other route, else the principal with its disabled_at.
type fakePrincipalStore struct {
	disabledAt map[string]int64
	asked      atomic.Int64
}

func newFakePrincipalStore(t *testing.T, disabledAt map[string]int64) (*fakePrincipalStore, string) {
	t.Helper()
	store := &fakePrincipalStore{disabledAt: disabledAt}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		store.asked.Add(1)
		id, found := strings.CutPrefix(r.URL.Path, "/principals/")
		if r.Method != http.MethodGet || !found {
			http.NotFound(w, r)
			return
		}
		disabled, known := store.disabledAt[id]
		if !known {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(map[string]string{"error": "not found: principal " + id})
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"id": id, "kind": "human", "disabled_at": disabled})
	}))
	t.Cleanup(server.Close)
	return store, server.URL
}

// knownTestPrincipals are the enabled principals every test harness's fake
// principal-store holds.
func knownTestPrincipals() map[string]int64 {
	return map[string]int64{testPrincipal: 0, "principal_000002": 0}
}

func TestAnUnknownOrDisabledPrincipalIsRefusedAtTheDoor(t *testing.T) {
	h := newHarness(t, nil)
	for _, principalID := range []string{"confirmation-smoke-check", "principal_000099", "principal_000003"} {
		if status, answer := h.call("GET", "/api/voice/utterances", nil, principalID); status != http.StatusForbidden {
			t.Fatalf("%s: GET /api/voice/utterances = %d %v, want 403", principalID, status, answer)
		}
	}
	if status, answer := h.call("GET", "/api/voice/utterances", nil, testPrincipal); status != http.StatusOK {
		t.Fatalf("known principal: %d %v", status, answer)
	}
}

func TestAConfirmedPrincipalIsAskedAboutOnceAMinute(t *testing.T) {
	fake, address := newFakePrincipalStore(t, knownTestPrincipals())
	now := time.Unix(1_800_000_000, 0)
	verifier := NewPrincipalStoreVerifier(address, "", func() time.Time { return now })
	for range 5 {
		if err := verifier.VerifyPrincipal(context.Background(), testPrincipal); err != nil {
			t.Fatal(err)
		}
	}
	if asked := fake.asked.Load(); asked != 1 {
		t.Fatalf("asked principal-store %d times within a minute, want 1", asked)
	}
	now = now.Add(verifiedPrincipalLifetime + time.Second)
	if err := verifier.VerifyPrincipal(context.Background(), testPrincipal); err != nil {
		t.Fatal(err)
	}
	if asked := fake.asked.Load(); asked != 2 {
		t.Fatalf("asked principal-store %d times after the minute, want 2", asked)
	}
	for range 2 {
		if err := verifier.VerifyPrincipal(context.Background(), "nobody"); !errors.Is(err, ErrUnknownPrincipal) {
			t.Fatalf("unknown principal: %v", err)
		}
	}
	if asked := fake.asked.Load(); asked != 4 {
		t.Fatalf("a refusal was remembered: asked %d times, want 4", asked)
	}
}

func TestPrincipalStoreBeingDownIsAFailureNotARefusal(t *testing.T) {
	verifier := NewPrincipalStoreVerifier("http://127.0.0.1:1", "", time.Now)
	err := verifier.VerifyPrincipal(context.Background(), testPrincipal)
	if err == nil || errors.Is(err, ErrUnknownPrincipal) || errors.Is(err, ErrDisabledPrincipal) {
		t.Fatalf("err = %v, want a failure to ask", err)
	}
}

func TestThePoolFillsNoOneForAnIdPrincipalStoreDoesNotHave(t *testing.T) {
	h := newHarness(t, map[string]string{"VOICE_INTAKE_POOL_SIZE": "1"})
	// A row a test once left behind, from before ids were checked.
	if _, _, err := h.store.CreateUtterance(Utterance{ClientUtteranceID: "stray", PrincipalID: "confirmation-smoke-check",
		Mode: "quick", Strategy: "endpoint", Trigger: "widget", ReceivedAtMs: time.Now().UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	// A known person with an utterance still gets a pool, so the test can
	// tell "skipped the unknown id" from "filled nobody".
	if _, _, err := h.store.CreateUtterance(Utterance{ClientUtteranceID: "known", PrincipalID: testPrincipal,
		Mode: "quick", Strategy: "endpoint", Trigger: "widget", ReceivedAtMs: time.Now().UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.Restore(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.pool.filling.Wait()
	created, _, _, _ := h.bridge.snapshot()
	filledKnown := false
	for _, creation := range created {
		if creation.PrincipalID == "confirmation-smoke-check" {
			t.Fatalf("a pooled session was started for an unknown id: %+v", creation)
		}
		filledKnown = filledKnown || creation.PrincipalID == testPrincipal
	}
	if !filledKnown {
		t.Fatalf("no pooled session for the known principal either: %+v", created)
	}
}

// A 404 that is not principal-store's own (a URL pointed at the wrong
// service or path gets Go's "404 page not found") is a failure to ask, so the
// door answers 502 and says why, instead of refusing everyone as unknown.
func TestAWrongRouteNotFoundIsAFailureNotARefusal(t *testing.T) {
	_, address := newFakePrincipalStore(t, knownTestPrincipals())
	verifier := NewPrincipalStoreVerifier(address+"/wrong-prefix", "", time.Now)
	err := verifier.VerifyPrincipal(context.Background(), testPrincipal)
	if err == nil || errors.Is(err, ErrUnknownPrincipal) || errors.Is(err, ErrDisabledPrincipal) {
		t.Fatalf("err = %v, want a failure to ask", err)
	}
	if !strings.Contains(err.Error(), "VOICE_INTAKE_PRINCIPAL_STORE_URL") {
		t.Fatalf("err = %v, want it to name the setting to check", err)
	}
	if err := NewPrincipalStoreVerifier(address, "", time.Now).VerifyPrincipal(context.Background(), "principal_000099"); !errors.Is(err, ErrUnknownPrincipal) {
		t.Fatalf("principal-store's own 404: err = %v, want ErrUnknownPrincipal", err)
	}
}

// A fake llm-bridge-server holding principal-store: it answers
// /principals/principals/{id} only to the service token, as the bridge's
// operator rule does.
func TestThroughTheBridgeTheVerifierAsksAtTheBridgePathWithTheServiceToken(t *testing.T) {
	const serviceToken = "test-service-token"
	var askedPaths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		askedPaths = append(askedPaths, r.URL.Path)
		if r.Header.Get("X-LLM-Bridge-Service-Token") != serviceToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		id, found := strings.CutPrefix(r.URL.Path, "/principals/principals/")
		if !found {
			http.NotFound(w, r)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"id": id, "kind": "human", "disabled_at": 0})
	}))
	t.Cleanup(server.Close)

	registry, err := NewSettingsRegistry(servicesettings.MapEnvironment(map[string]string{
		"LLMBRIDGE_SERVICE_TOKEN":                serviceToken,
		"VOICE_INTAKE_LLM_BRIDGE_URL":            server.URL + "/",
		"VOICE_INTAKE_STORES_THROUGH_LLM_BRIDGE": "true",
	}))
	if err != nil {
		t.Fatal(err)
	}
	endpoints, err := AbsorbedStoreEndpointsFrom(registry)
	if err != nil {
		t.Fatal(err)
	}
	if endpoints.ModelStoreURL != server.URL+"/models" {
		t.Errorf("model-store URL = %q, want %q", endpoints.ModelStoreURL, server.URL+"/models")
	}
	verifier := NewPrincipalStoreVerifier(endpoints.PrincipalStoreURL, endpoints.ServiceToken, time.Now)
	if err := verifier.VerifyPrincipal(context.Background(), testPrincipal); err != nil {
		t.Fatalf("VerifyPrincipal = %v, want nil", err)
	}
	if want := []string{"/principals/principals/" + testPrincipal}; strings.Join(askedPaths, ",") != strings.Join(want, ",") {
		t.Errorf("asked %v, want %v", askedPaths, want)
	}
}
