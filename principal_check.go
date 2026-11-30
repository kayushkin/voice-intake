package voiceintake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// ErrUnknownPrincipal is a principal id principal-store does not have.
var ErrUnknownPrincipal = errors.New("principal-store has no such principal")

// ErrDisabledPrincipal is a principal principal-store has disabled.
var ErrDisabledPrincipal = errors.New("principal-store has disabled this principal")

// PrincipalVerifier says whether an id names an enabled principal in
// principal-store, the service that owns them. Every request and every pool
// refill checks through it, so an id that was never a principal (a test's
// made-up name, say) is refused at the door instead of being remembered and
// retried at every start.
type PrincipalVerifier interface {
	VerifyPrincipal(ctx context.Context, principalID string) error
}

// PrincipalStoreVerifier asks principal-store's GET /principals/{id}, sending
// llm-bridge-server's service token when it has one, as it does when the
// bridge holds principal-store. A
// principal it confirmed is believed for verifiedPrincipalLifetime, so a
// phone streaming audio every 200 ms does not ask once per chunk; a refusal
// or a failure to ask is never kept.
type PrincipalStoreVerifier struct {
	baseURL      string
	serviceToken string
	httpClient   *http.Client
	now          func() time.Time

	mutex      sync.Mutex
	verifiedAt map[string]time.Time
}

const verifiedPrincipalLifetime = time.Minute

// NewPrincipalStoreVerifier checks against the principal-store at baseURL,
// sending serviceToken as X-LLM-Bridge-Service-Token unless it is empty.
func NewPrincipalStoreVerifier(baseURL, serviceToken string, now func() time.Time) *PrincipalStoreVerifier {
	return &PrincipalStoreVerifier{baseURL: strings.TrimRight(baseURL, "/"), serviceToken: serviceToken, httpClient: &http.Client{Timeout: 5 * time.Second},
		now: now, verifiedAt: map[string]time.Time{}}
}

// VerifyPrincipal answers nil for an enabled principal, ErrUnknownPrincipal
// or ErrDisabledPrincipal for one that may not act, and any other error when
// principal-store could not be asked.
func (verifier *PrincipalStoreVerifier) VerifyPrincipal(ctx context.Context, principalID string) error {
	verifier.mutex.Lock()
	verifiedAt, seen := verifier.verifiedAt[principalID]
	verifier.mutex.Unlock()
	if seen && verifier.now().Sub(verifiedAt) < verifiedPrincipalLifetime {
		return nil
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, verifier.baseURL+"/principals/"+url.PathEscape(principalID), nil)
	if err != nil {
		return err
	}
	if verifier.serviceToken != "" {
		request.Header.Set("X-LLM-Bridge-Service-Token", verifier.serviceToken)
	}
	response, err := verifier.httpClient.Do(request)
	if err != nil {
		return fmt.Errorf("asking principal-store about %q: %w", principalID, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return fmt.Errorf("reading principal-store's answer about %q: %w", principalID, err)
	}
	switch {
	case response.StatusCode == http.StatusNotFound:
		// principal-store answers a missing principal with its own JSON
		// {"error": …}. Go's plain "404 page not found" is the answer for a
		// route that does not exist, so the URL is wrong, and refusing
		// everyone as unknown would hide that.
		var refusal struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(body, &refusal) != nil || refusal.Error == "" {
			return fmt.Errorf("asking principal-store about %q: GET %s answered 404 without principal-store's JSON error, which is the answer for a route that does not exist: check VOICE_INTAKE_PRINCIPAL_STORE_URL, or VOICE_INTAKE_LLM_BRIDGE_URL when VOICE_INTAKE_STORES_THROUGH_LLM_BRIDGE is true (body: %s)",
				principalID, request.URL, strings.TrimSpace(string(body)))
		}
		return fmt.Errorf("%w: %q (%s)", ErrUnknownPrincipal, principalID, refusal.Error)
	case response.StatusCode != http.StatusOK:
		return fmt.Errorf("asking principal-store about %q: it answered %s", principalID, response.Status)
	}
	var principal struct {
		ID         string `json:"id"`
		DisabledAt int64  `json:"disabled_at"`
	}
	if err := json.Unmarshal(body, &principal); err != nil {
		return fmt.Errorf("reading principal-store's answer about %q: %w", principalID, err)
	}
	if principal.ID != principalID {
		return fmt.Errorf("principal-store answered for %q when asked about %q", principal.ID, principalID)
	}
	if principal.DisabledAt != 0 {
		return fmt.Errorf("%w: %q", ErrDisabledPrincipal, principalID)
	}
	verifier.mutex.Lock()
	verifier.verifiedAt[principalID] = verifier.now()
	verifier.mutex.Unlock()
	return nil
}
