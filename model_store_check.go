package voiceintake

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/kayushkin/llm-bridge/servicesettings"
)

// ModelStoreChecks checks a new addressee_check_model_role, default_model or
// raised_model against model-store before PATCH /api/voice/settings writes
// it: at model-store's own URL, or, with stores_through_llm_bridge, at the
// bridge's /models prefix with the service token. The paths are the same in
// both places (AbsorbedStoreEndpoints).
type ModelStoreChecks struct {
	modelStoreURL string
	serviceToken  string
	client        *http.Client
}

// NewModelStoreChecks asks model-store where endpoints say it answers.
func NewModelStoreChecks(endpoints AbsorbedStoreEndpoints) *ModelStoreChecks {
	return &ModelStoreChecks{
		modelStoreURL: endpoints.ModelStoreURL,
		serviceToken:  endpoints.ServiceToken,
		client:        &http.Client{Timeout: 10 * time.Second},
	}
}

// modelStoreRoles is the part of model-store's GET /api/roles answer a role
// check reads: roles maps each role to its first model, so its keys are the
// roles there are. (The answer also carries "models", each role's whole
// list, and "canonical", the role names model-store defines.)
type modelStoreRoles struct {
	Roles map[string]string `json:"roles"`
}

// CheckRole answers nil when model-store has role, an error naming the
// roles it has when it does not, and an error wrapping
// servicesettings.ErrSettingOwnerUnavailable when model-store could not be
// asked or answered in a shape this does not read.
func (c *ModelStoreChecks) CheckRole(ctx context.Context, role string) error {
	var answer modelStoreRoles
	if err := c.getJSON(ctx, "/api/roles", &answer); err != nil {
		return fmt.Errorf("%w: model-store: %v", servicesettings.ErrSettingOwnerUnavailable, err)
	}
	if answer.Roles == nil {
		return fmt.Errorf("%w: model-store: GET /api/roles answered no roles object", servicesettings.ErrSettingOwnerUnavailable)
	}
	if _, found := answer.Roles[role]; found {
		return nil
	}
	known := make([]string, 0, len(answer.Roles))
	for name := range answer.Roles {
		known = append(known, name)
	}
	sort.Strings(known)
	return fmt.Errorf("model-store has no role %q; it has %s", role, strings.Join(known, ", "))
}

// CheckModel answers nil when model-store has a model with id model.
func (c *ModelStoreChecks) CheckModel(ctx context.Context, model string) error {
	var models []struct {
		ID string `json:"id"`
	}
	if err := c.getJSON(ctx, "/api/models", &models); err != nil {
		return fmt.Errorf("%w: model-store: %v", servicesettings.ErrSettingOwnerUnavailable, err)
	}
	for _, known := range models {
		if known.ID == model {
			return nil
		}
	}
	return fmt.Errorf("model-store has no model with id %q", model)
}

// getJSON sends the service token as X-LLM-Bridge-Service-Token unless it is
// empty, which it is when model-store is asked at its own URL.
func (c *ModelStoreChecks) getJSON(ctx context.Context, path string, into any) error {
	url := c.modelStoreURL + path
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if c.serviceToken != "" {
		request.Header.Set("X-LLM-Bridge-Service-Token", c.serviceToken)
	}
	response, err := c.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s answered %d", url, response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(into); err != nil {
		return fmt.Errorf("GET %s: %w", url, err)
	}
	return nil
}
