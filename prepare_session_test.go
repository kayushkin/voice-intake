package voiceintake

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func (b *fakeBridge) preparedSessions() []string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return append([]string(nil), b.prepared...)
}

// say sends one segment and finishes the utterance.
func (h *harness) say(clientID, text string) string {
	h.t.Helper()
	utteranceID := h.createUtterance(clientID)
	h.postSegment(utteranceID, 0, text, time.Now().UnixMilli())
	h.finish(utteranceID)
	return utteranceID
}

// The bridge sends a session's last turn again to every new reader, and a
// prepared session has one: its "ready" must never reach the person.
func TestAWaitingSessionIsPreparedAndItsReplyIsNeverTheAnswer(t *testing.T) {
	h := newHarness(t, map[string]string{"VOICE_INTAKE_POOL_SIZE": "1"})
	h.pool.Fill(testPrincipal)
	h.pool.WaitForFills()
	_, ids, _, _ := h.bridge.snapshot()
	if got := h.bridge.preparedSessions(); len(got) != 1 || got[0] != ids[0] {
		t.Fatalf("prepared %v, want the waiting session %s", got, ids[0])
	}
	again := h.bridge.stream(ids[0])
	again <- fakeEvent("user_message", ids[0], "", preparationMessage)
	again <- fakeEvent("block", ids[0], "msg_preparation", "")
	again <- fakeEvent("result", ids[0], "msg_preparation", "ready")

	utteranceID := h.say("weather", "what's the weather like")
	events := h.followUntilDone(utteranceID)
	results := 0
	for _, event := range events {
		if event.name != eventSessionEvent {
			continue
		}
		encoded, _ := json.Marshal(event.data)
		if strings.Contains(string(encoded), "msg_preparation") || strings.Contains(string(encoded), "ready") {
			t.Fatalf("the preparation reached the phone: %s", encoded)
		}
		if strings.Contains(string(encoded), `"type":"result"`) {
			results++
		}
	}
	if results != 1 {
		t.Fatalf("%d results reached the phone, want the answer alone", results)
	}
	_, record := h.call("GET", "/api/voice/utterances/"+utteranceID, nil, testPrincipal)
	if session := record["sessions"].([]any)[0].(map[string]any); session["session_id"] != ids[0] || session["reply_text"] != "answer to what's the weather like" {
		t.Fatalf("session = %v, want the prepared one with the answer", session)
	}
}

func TestWordsThatComeDuringThePreparationWaitForThatSession(t *testing.T) {
	h := newHarness(t, map[string]string{"VOICE_INTAKE_POOL_SIZE": "1"})
	h.bridge.mutex.Lock()
	h.bridge.resultWait = 300 * time.Millisecond
	h.bridge.mutex.Unlock()
	h.pool.Fill(testPrincipal)
	waitFor(t, "the preparation to begin", func() bool { return len(h.bridge.preparedSessions()) == 1 })
	h.followUntilDone(h.say("early", "add milk to my grocery list"))
	h.pool.WaitForFills()
	_, ids, sent, _ := h.bridge.snapshot()
	if answered := sessionByText(t, ids, sent, "add milk to my grocery list"); answered != ids[0] {
		t.Fatalf("the words went to %s, want the session being prepared, %s", answered, ids[0])
	}
}

func TestASessionThatCannotBePreparedIsGivenUpAndTheWordsStillGo(t *testing.T) {
	h := newHarness(t, map[string]string{"VOICE_INTAKE_POOL_SIZE": "1"})
	h.bridge.mutex.Lock()
	h.bridge.preparationFails = true
	h.bridge.mutex.Unlock()
	h.pool.Fill(testPrincipal)
	h.pool.WaitForFills()
	_, ids, _, stopped := h.bridge.snapshot()
	if len(ids) != 1 || !contains(stopped, ids[0]) {
		t.Fatalf("sessions %v, stopped %v; want the one that failed given up", ids, stopped)
	}
	h.followUntilDone(h.say("unprepared", "add milk to my grocery list"))
	h.pool.WaitForFills()
	_, ids, sent, stopped := h.bridge.snapshot()
	if answered := sessionByText(t, ids, sent, "add milk to my grocery list"); contains(stopped, answered) {
		t.Fatalf("the words went to %s, which was given up", answered)
	}
}

// A restart in the middle of a preparation leaves a session nobody knows is
// ready.
func TestASessionLeftUnpreparedByARestartIsReplaced(t *testing.T) {
	h := newHarness(t, map[string]string{"VOICE_INTAKE_POOL_SIZE": "1"})
	settings := h.pool.settings()
	unprepared := PooledSession{SessionID: "br_interrupted", PrincipalID: testPrincipal, InstanceID: settings.InstanceID, Effort: settings.DefaultEffort,
		Model: settings.DefaultModel, WorkingDirectory: settings.WorkingDirectory, CreatedAtMs: time.Now().UnixMilli()}
	if err := h.store.InsertPooledSession(unprepared); err != nil {
		t.Fatal(err)
	}
	if err := h.pool.Restore(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.pool.WaitForFills()
	_, ids, _, stopped := h.bridge.snapshot()
	if !contains(stopped, "br_interrupted") || len(ids) != 1 {
		t.Fatalf("stopped %v, started %v; want the unprepared one replaced", stopped, ids)
	}
	waiting, err := h.store.WaitingPooledSessions()
	if err != nil || len(waiting) != 1 || waiting[0].PreparedAtMs == 0 {
		t.Fatalf("waiting = %+v (%v), want one prepared session", waiting, err)
	}
}

func TestPreparationCanBeTurnedOff(t *testing.T) {
	h := newHarness(t, map[string]string{"VOICE_INTAKE_POOL_SIZE": "1", "VOICE_INTAKE_PREPARE_WAITING_SESSIONS": "false"})
	h.pool.Fill(testPrincipal)
	h.pool.WaitForFills()
	if got := h.bridge.preparedSessions(); len(got) != 0 {
		t.Fatalf("prepared %v with the setting off", got)
	}
	h.followUntilDone(h.say("plain", "add milk to my grocery list"))
	_, ids, sent, _ := h.bridge.snapshot()
	if answered := sessionByText(t, ids, sent, "add milk to my grocery list"); answered != ids[0] {
		t.Fatalf("the words went to %s, want the waiting session %s", answered, ids[0])
	}
}

func TestPreparationIsTurnedOnFromTheSettingsPage(t *testing.T) {
	h := newHarness(t, map[string]string{"VOICE_INTAKE_POOL_SIZE": "1", "VOICE_INTAKE_PREPARE_WAITING_SESSIONS": "false"})
	h.pool.Fill(testPrincipal)
	h.pool.WaitForFills()
	if status, _ := h.call("PATCH", "/api/voice/settings", map[string]any{"prepare_waiting_sessions": "yes"}, testPrincipal); status != http.StatusBadRequest {
		t.Fatalf("a word for an on or off setting = %d, want 400", status)
	}
	if status, answer := h.call("PATCH", "/api/voice/settings", map[string]any{"prepare_waiting_sessions": true}, testPrincipal); status != http.StatusOK || answer["prepare_waiting_sessions"] != true {
		t.Fatalf("turn it on = %d %v", status, answer)
	}
	// The unprepared session no longer matches the settings, so a prepared
	// one takes its place.
	waitFor(t, "a prepared session", func() bool { return len(h.bridge.preparedSessions()) == 1 })
	h.pool.WaitForFills()
	if _, ids, _, stopped := h.bridge.snapshot(); !contains(stopped, ids[0]) {
		t.Fatalf("stopped %v, want the unprepared session %s given up", stopped, ids[0])
	}
}

// Only Claude Code needs to be asked for words as they are written.
func TestAClaudeCodeSessionIsAskedForWordsAsTheyAreWritten(t *testing.T) {
	var config map[string]any
	mux := http.NewServeMux()
	mux.HandleFunc("GET /instances", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`[{"id":"instance_claude","harness_type":"claude_code"},{"id":"instance_codex","harness_type":"codex"}]`))
	})
	mux.HandleFunc("POST /sessions", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			HarnessConfig map[string]any `json:"harness_config"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		config = request.HarnessConfig
		w.Write([]byte(`{"session_id":"br_1"}`))
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	bridge := NewHTTPSessionBridge(server.URL, "token")
	for instanceID, want := range map[string]any{"instance_claude": true, "instance_codex": nil} {
		if _, err := bridge.CreateSession(context.Background(), SessionCreation{PrincipalID: testPrincipal, InstanceID: instanceID, Model: "model", Effort: "low"}); err != nil {
			t.Fatal(err)
		}
		if config["include_partial_messages"] != want || config["effort"] != "low" {
			t.Fatalf("%s: harness_config = %v, want include_partial_messages %v", instanceID, config, want)
		}
	}
}

func briefingProgram(t *testing.T, script string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "briefing")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestAWaitingSessionIsBriefedForItsPersonAlone(t *testing.T) {
	h := newHarness(t, map[string]string{"VOICE_INTAKE_POOL_SIZE": "1"})
	t.Setenv("LLMBRIDGE_SERVICE_TOKEN", "a secret of this service")
	h.pool.SetBriefings(BriefingCommands{testPrincipal: briefingProgram(t, `echo "Dentist at 3 for $VOICE_INTAKE_BRIEFING_PRINCIPAL_ID, token [$LLMBRIDGE_SERVICE_TOKEN]"`)})
	h.pool.Fill(testPrincipal)
	h.pool.Fill("principal_999999")
	h.pool.WaitForFills()
	created, ids, _, _ := h.bridge.snapshot()
	if len(ids) != 2 || len(h.bridge.preparedSessions()) != 2 {
		t.Fatalf("sessions %v, prepared %v; want one prepared for each person", ids, h.bridge.preparedSessions())
	}
	mine := ids[0]
	if created[0].PrincipalID != testPrincipal {
		mine = ids[1]
	}
	h.bridge.mutex.Lock()
	briefed := append([]string(nil), h.bridge.briefed...)
	h.bridge.mutex.Unlock()
	if want := mine + ": Dentist at 3 for " + testPrincipal + ", token []"; len(briefed) != 1 || briefed[0] != want {
		t.Fatalf("briefed %q, want only %q", briefed, want)
	}
}

func TestABriefingThatFailsLeavesThePreparedSessionInUse(t *testing.T) {
	for name, script := range map[string]string{"fails": "echo no calendar >&2; exit 3", "prints too much": "head -c 40000 /dev/zero | tr '\\0' x"} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, map[string]string{"VOICE_INTAKE_POOL_SIZE": "1"})
			h.pool.SetBriefings(BriefingCommands{testPrincipal: briefingProgram(t, script)})
			h.pool.Fill(testPrincipal)
			h.pool.WaitForFills()
			if len(h.bridge.briefed) != 0 {
				t.Fatalf("briefed %.80q, want nothing sent", h.bridge.briefed)
			}
			h.followUntilDone(h.say("unbriefed", "add milk to my grocery list"))
			_, ids, sent, _ := h.bridge.snapshot()
			if answered := sessionByText(t, ids, sent, "add milk to my grocery list"); answered != ids[0] {
				t.Fatalf("the words went to %s, want the prepared session %s", answered, ids[0])
			}
		})
	}
}
