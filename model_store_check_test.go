package voiceintake

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kayushkin/llm-bridge/servicesettings"
)

// modelStoreRolesAnswer is model-store's GET /api/roles answer in the shape
// it serves (read from a live model-store on 2026-11-30, names made up):
// roles is an object of each role's first model, not a list. Until then the
// role check read it as a list, failed to decode it, and every change of
// addressee_check_model_role was a 502.
const modelStoreRolesAnswer = `{
  "canonical": ["best", "default", "efficient", "turn-end-signal"],
  "models": {"best": ["model-a"], "default": ["model-b"], "efficient": ["model-c", "model-d"], "turn-end-signal": ["model-d"]},
  "roles": {"best": "model-a", "default": "model-b", "efficient": "model-c", "turn-end-signal": "model-d"}
}`

const modelStoreModelsAnswer = `[{"id": "model-a", "enabled": true}, {"id": "model-b", "enabled": true}]`

// fakeModelStore answers /api/roles and /api/models under prefix, and only
// with serviceToken when that is set, as llm-bridge-server does for its
// /models/ routes.
func fakeModelStore(t *testing.T, prefix, serviceToken string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if serviceToken != "" && r.Header.Get("X-LLM-Bridge-Service-Token") != serviceToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case prefix + "/api/roles":
			w.Write([]byte(modelStoreRolesAnswer))
		case prefix + "/api/models":
			w.Write([]byte(modelStoreModelsAnswer))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func checkModelStoreChecks(t *testing.T, checks *ModelStoreChecks) {
	t.Helper()
	ctx := context.Background()
	if err := checks.CheckRole(ctx, "efficient"); err != nil {
		t.Errorf("CheckRole(efficient) = %v, want nil", err)
	}
	err := checks.CheckRole(ctx, "fastest")
	if err == nil || errors.Is(err, servicesettings.ErrSettingOwnerUnavailable) {
		t.Fatalf("CheckRole(fastest) = %v, want a refusal that is not the owner being unavailable", err)
	}
	if !strings.Contains(err.Error(), "best, default, efficient, turn-end-signal") {
		t.Errorf("CheckRole(fastest) = %v, want it to name the roles there are", err)
	}
	if err := checks.CheckModel(ctx, "model-b"); err != nil {
		t.Errorf("CheckModel(model-b) = %v, want nil", err)
	}
	if err := checks.CheckModel(ctx, "model-z"); err == nil || errors.Is(err, servicesettings.ErrSettingOwnerUnavailable) {
		t.Errorf("CheckModel(model-z) = %v, want a refusal", err)
	}
}

func TestTheModelRoleCheckReadsModelStoresRolesObject(t *testing.T) {
	server := fakeModelStore(t, "", "")
	registry, err := NewSettingsRegistry(servicesettings.MapEnvironment(map[string]string{"VOICE_INTAKE_MODEL_STORE_URL": server.URL + "/"}))
	if err != nil {
		t.Fatal(err)
	}
	endpoints, err := AbsorbedStoreEndpointsFrom(registry)
	if err != nil {
		t.Fatal(err)
	}
	checkModelStoreChecks(t, NewModelStoreChecks(endpoints))
}

// With stores_through_llm_bridge on, the same checks ask the bridge's
// /models/ prefix with the service token.
func TestTheModelRoleCheckWorksThroughTheBridgesModelsPrefix(t *testing.T) {
	const serviceToken = "a-service-token"
	server := fakeModelStore(t, "/models", serviceToken)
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
	checkModelStoreChecks(t, NewModelStoreChecks(endpoints))

	// Without the token the bridge answers 401, and that is the owner being
	// unavailable (a 502 to the PATCH), never a verdict on the role.
	withoutToken := NewModelStoreChecks(AbsorbedStoreEndpoints{ModelStoreURL: endpoints.ModelStoreURL})
	if err := withoutToken.CheckRole(context.Background(), "efficient"); !errors.Is(err, servicesettings.ErrSettingOwnerUnavailable) {
		t.Errorf("CheckRole with no token = %v, want ErrSettingOwnerUnavailable", err)
	}
}

// An answer in a shape the check does not read is the owner being
// unavailable, not "no such role": a list where the object belongs, or no
// roles at all.
func TestAModelStoreAnswerOfAnotherShapeIsNotAVerdict(t *testing.T) {
	for name, answer := range map[string]string{
		"roles as a list": `{"roles": ["best", "efficient"]}`,
		"no roles":        `{"canonical": ["best"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(answer)) }))
			defer server.Close()
			checks := NewModelStoreChecks(AbsorbedStoreEndpoints{ModelStoreURL: server.URL})
			if err := checks.CheckRole(context.Background(), "efficient"); !errors.Is(err, servicesettings.ErrSettingOwnerUnavailable) {
				t.Errorf("CheckRole = %v, want ErrSettingOwnerUnavailable", err)
			}
		})
	}
}
