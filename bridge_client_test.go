package voiceintake

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

// fakeBridgeNotFound answers the three routes voice-intake reads a 404 from
// as llm-bridge-server does for a missing id: http.Error with "session not
// found" or "signal not found". Every other path gets Go's router 404.
func fakeBridgeNotFound(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "session not found", http.StatusNotFound)
	})
	mux.HandleFunc("POST /sessions/{id}/send", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "session not found", http.StatusNotFound)
	})
	mux.HandleFunc("POST /signals/{id}/answer", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") == "signal_of_a_gone_session" {
			http.Error(w, "session not found", http.StatusNotFound)
			return
		}
		http.Error(w, "signal not found", http.StatusNotFound)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server.URL
}

func TestTheBridgesOwnNotFoundIsAMissingTarget(t *testing.T) {
	bridge := NewHTTPSessionBridge(fakeBridgeNotFound(t), "token")
	ctx := context.Background()
	if err := bridge.CheckSessionOwner(ctx, testPrincipal, "br_gone"); !errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("CheckSessionOwner: %v, want ErrTargetNotFound", err)
	}
	if err := bridge.SendMessageAsPerson(ctx, testPrincipal, "br_gone", "hello"); !errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("SendMessageAsPerson: %v, want ErrTargetNotFound", err)
	}
	for _, signalID := range []string{"signal_gone", "signal_of_a_gone_session"} {
		if _, err := bridge.AnswerSignal(ctx, testPrincipal, signalID, map[string]string{"q": "a"}); !errors.Is(err, ErrTargetNotFound) {
			t.Fatalf("AnswerSignal(%s): %v, want ErrTargetNotFound", signalID, err)
		}
	}
}

// A bridge URL pointed at the wrong service or path gets Go's "404 page not
// found" on every route. That is a broken setting, not a missing session, and
// must not reach the phone as "not found".
func TestAWrongRouteNotFoundIsNotAMissingTarget(t *testing.T) {
	bridge := NewHTTPSessionBridge(fakeBridgeNotFound(t)+"/wrong-prefix", "token")
	ctx := context.Background()
	if err := bridge.CheckSessionOwner(ctx, testPrincipal, "br_1"); err == nil || errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("CheckSessionOwner: %v, want an error that is not ErrTargetNotFound", err)
	}
	if err := bridge.SendMessageAsPerson(ctx, testPrincipal, "br_1", "hello"); err == nil || errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("SendMessageAsPerson: %v, want an error that is not ErrTargetNotFound", err)
	}
	if _, err := bridge.AnswerSignal(ctx, testPrincipal, "signal_1", map[string]string{"q": "a"}); err == nil || errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("AnswerSignal: %v, want an error that is not ErrTargetNotFound", err)
	}
}
