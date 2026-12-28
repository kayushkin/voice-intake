package voiceintake

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/kayushkin/llm-bridge/msg"
)

// SessionCreation is what a new voice session is started with.
type SessionCreation struct {
	PrincipalID      string
	InstanceID       string
	Effort           string
	Model            string
	WorkingDirectory string
	DisplayName      string
	// ServiceTier is the provider's speed tier, passed to the harness as
	// service_tier; empty passes none.
	ServiceTier string
	// MaxBudgetUSD is the session's spend ceiling; zero sets none.
	MaxBudgetUSD float64
}

// BridgeEvent is one llm-bridge-server event, passed on unchanged.
type BridgeEvent struct {
	Type string
	Data json.RawMessage
}

// SessionBridge is everything voice-intake asks of llm-bridge-server.
type SessionBridge interface {
	CreateSession(ctx context.Context, creation SessionCreation) (string, error)
	SendMessage(ctx context.Context, sessionID, text string) error
	StopSession(ctx context.Context, sessionID string) error
	// InterruptSession stops the turn a session is running and leaves the
	// session alive: its next message starts a new turn.
	InterruptSession(ctx context.Context, sessionID string) error
	ArchiveSession(ctx context.Context, sessionID string) error
	RenameSession(ctx context.Context, sessionID, displayName string) error
	SessionState(ctx context.Context, sessionID string) (string, error)
	// StreamSessionEvents calls connected once the stream is open, then
	// deliver for each event until deliver returns false, the stream ends or
	// ctx is done.
	StreamSessionEvents(ctx context.Context, sessionID string, connected func(), deliver func(BridgeEvent) bool) error
	ShareFile(ctx context.Context, sessionID, filename, contentType string, content []byte) error
	InstanceExists(ctx context.Context, instanceID string) (bool, error)
	// InstanceOneshot is one model call on an instance with no session.
	InstanceOneshot(ctx context.Context, instanceID, model, systemPrompt, prompt string) (OneshotAnswer, error)

	// CreateChatSession starts an ordinary chat session for the person, on
	// the instance the chat's New button would pick, and answers its id and
	// that instance.
	CreateChatSession(ctx context.Context, principalID, displayName string) (sessionID, instanceID string, err error)
	// CheckSessionOwner answers ErrTargetNotFound unless the session exists
	// and the person may reach it.
	CheckSessionOwner(ctx context.Context, principalID, sessionID string) error
	// OpenQuestionOf reads the person's open question signal and the
	// questions that resolve with it: ErrTargetNotFound for none,
	// ErrSignalNotAnswerable for a notification or a closed one.
	OpenQuestionOf(ctx context.Context, principalID, signalID string) (OpenQuestion, error)
	// SendMessageAsPerson sends text into a session as the person, so the
	// bridge refuses a session that is not theirs.
	SendMessageAsPerson(ctx context.Context, principalID, sessionID, text string) error
	// AnswerSignal answers a question group through POST
	// /signals/{id}/answer and says how the bridge delivered it:
	// "parked_hook" or "message".
	AnswerSignal(ctx context.Context, principalID, signalID string, answers map[string]string) (string, error)
}

// OneshotAnswer is the bridge's answer to a oneshot call.
type OneshotAnswer struct {
	Text  string `json:"text"`
	Model string `json:"model"`
}

// HTTPSessionBridge calls llm-bridge-server as the internal service.
type HTTPSessionBridge struct {
	BaseURL      string
	ServiceToken string
	Client       *http.Client
	// StreamClient has no overall timeout: an event stream stays open for
	// the length of a turn.
	StreamClient *http.Client

	harnessByInstance sync.Map
}

// NewHTTPSessionBridge builds a bridge client.
func NewHTTPSessionBridge(baseURL, serviceToken string) *HTTPSessionBridge {
	return &HTTPSessionBridge{
		BaseURL:      strings.TrimRight(baseURL, "/"),
		ServiceToken: serviceToken,
		Client:       &http.Client{Timeout: 60 * time.Second},
		StreamClient: &http.Client{},
	}
}

// voiceSessionPurpose and voiceSessionOrigin classify every session this
// service creates. They are real conversations with the person, so they are
// interactive and appear in that person's chat.
const (
	voiceSessionPurpose = "voice"
	voiceSessionOrigin  = "voice-intake"
)

func (b *HTTPSessionBridge) request(ctx context.Context, method, path, principalID string, body io.Reader, contentType string) (*http.Request, error) {
	request, err := http.NewRequestWithContext(ctx, method, b.BaseURL+path, body)
	if err != nil {
		return nil, err
	}
	request.Header.Set("X-LLM-Bridge-Service-Token", b.ServiceToken)
	if principalID != "" {
		request.Header.Set("X-Principal-Id", principalID)
	}
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	return request, nil
}

func (b *HTTPSessionBridge) do(ctx context.Context, method, path, principalID string, body any, answer any) error {
	var reader io.Reader
	contentType := ""
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(encoded)
		contentType = "application/json"
	}
	request, err := b.request(ctx, method, path, principalID, reader, contentType)
	if err != nil {
		return err
	}
	response, err := b.Client.Do(request)
	if err != nil {
		return fmt.Errorf("llm-bridge-server %s %s: %w", method, path, err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	if err != nil {
		return fmt.Errorf("llm-bridge-server %s %s: read answer: %w", method, path, err)
	}
	if response.StatusCode/100 != 2 {
		return bridgeStatusError{status: response.StatusCode, body: strings.TrimSpace(string(responseBody)),
			message: fmt.Sprintf("llm-bridge-server %s %s answered %d: %s", method, path, response.StatusCode, strings.TrimSpace(string(responseBody)))}
	}
	if answer != nil {
		if err := json.Unmarshal(responseBody, answer); err != nil {
			return fmt.Errorf("llm-bridge-server %s %s: decode answer: %w", method, path, err)
		}
	}
	return nil
}

// instanceHarness reads the harness type of an instance from the bridge,
// which owns it, and keeps the answer: an instance's harness does not change.
func (b *HTTPSessionBridge) instanceHarness(ctx context.Context, instanceID string) (string, error) {
	if harness, ok := b.harnessByInstance.Load(instanceID); ok {
		return harness.(string), nil
	}
	instances, err := b.instances(ctx)
	if err != nil {
		return "", err
	}
	for _, instance := range instances {
		if instance.ID == instanceID {
			b.harnessByInstance.Store(instanceID, instance.HarnessType)
			return instance.HarnessType, nil
		}
	}
	return "", fmt.Errorf("llm-bridge-server has no instance %q", instanceID)
}

type bridgeInstance struct {
	ID          string `json:"id"`
	HarnessType string `json:"harness_type"`
	Enabled     bool   `json:"enabled"`
}

// bridgeStatusError is a refusal from the bridge, with its status and body.
type bridgeStatusError struct {
	status  int
	body    string
	message string
}

func (e bridgeStatusError) Error() string { return e.message }

// The bodies llm-bridge-server writes with a 404 when the session or signal
// is missing or belongs to someone else (http.Error, so plain text). Any other
// 404, such as Go's "404 page not found" for a route the server does not
// have, means the bridge URL is wrong, and must stay an error.
const (
	bridgeSessionNotFoundBody = "session not found"
	bridgeSignalNotFoundBody  = "signal not found"
)

// bridgeAnsweredNotFound is true when err is the bridge's own 404 with one of
// the given bodies.
func bridgeAnsweredNotFound(err error, bodies ...string) bool {
	var statusError bridgeStatusError
	if !errors.As(err, &statusError) || statusError.status != http.StatusNotFound {
		return false
	}
	return slices.Contains(bodies, statusError.body)
}

func bridgeStatusOf(err error) int {
	var statusError bridgeStatusError
	if errors.As(err, &statusError) {
		return statusError.status
	}
	return 0
}

func (b *HTTPSessionBridge) instances(ctx context.Context) ([]bridgeInstance, error) {
	var instances []bridgeInstance
	if err := b.do(ctx, http.MethodGet, "/instances", "", nil, &instances); err != nil {
		return nil, err
	}
	return instances, nil
}

// InstanceExists asks the bridge whether it has the instance.
func (b *HTTPSessionBridge) InstanceExists(ctx context.Context, instanceID string) (bool, error) {
	instances, err := b.instances(ctx)
	if err != nil {
		return false, err
	}
	for _, instance := range instances {
		if instance.ID == instanceID {
			return true, nil
		}
	}
	return false, nil
}

// CreateSession starts a session as the person, so it is theirs and shows in
// their chat.
func (b *HTTPSessionBridge) CreateSession(ctx context.Context, creation SessionCreation) (string, error) {
	if creation.InstanceID == "" {
		return "", fmt.Errorf("no instance_id is set, so there is nowhere to start a session")
	}
	harness, err := b.instanceHarness(ctx, creation.InstanceID)
	if err != nil {
		return "", err
	}
	harnessConfig := map[string]any{}
	if harness == string(msg.HarnessClaudeCode) {
		// Without it Claude Code hands over each finished paragraph; Codex
		// always sends words as they are written.
		harnessConfig["include_partial_messages"] = true
	}
	if creation.Effort != "" {
		harnessConfig["effort"] = creation.Effort
	}
	if creation.Model != "" {
		harnessConfig["model"] = creation.Model
	}
	if creation.ServiceTier != "" {
		harnessConfig["service_tier"] = creation.ServiceTier
	}
	encodedConfig, err := json.Marshal(harnessConfig)
	if err != nil {
		return "", err
	}
	request := msg.CreateSessionRequest{
		Harness:       msg.Harness(harness),
		InstanceID:    creation.InstanceID,
		DisplayName:   creation.DisplayName,
		PrincipalID:   creation.PrincipalID,
		AutoStart:     true,
		Type:          msg.SessionTypeInteractive,
		Purpose:       voiceSessionPurpose,
		Origin:        voiceSessionOrigin,
		HarnessConfig: encodedConfig,
		WorkingDir:    creation.WorkingDirectory,
	}
	if creation.MaxBudgetUSD > 0 {
		budget := creation.MaxBudgetUSD
		request.MaxBudget = &budget
	}
	var answer struct {
		SessionID string `json:"session_id"`
	}
	if err := b.do(ctx, http.MethodPost, "/sessions", creation.PrincipalID, request, &answer); err != nil {
		return "", err
	}
	if answer.SessionID == "" {
		return "", fmt.Errorf("llm-bridge-server POST /sessions answered with no session_id")
	}
	return answer.SessionID, nil
}

// InstanceOneshot calls POST /instances/{id}/oneshot, which takes a model.
func (b *HTTPSessionBridge) InstanceOneshot(ctx context.Context, instanceID, model, systemPrompt, prompt string) (OneshotAnswer, error) {
	var answer OneshotAnswer
	request := msg.OneShotRequest{Prompt: prompt, SystemPrompt: systemPrompt, Model: model, Caller: "voice-intake-replay"}
	err := b.do(ctx, http.MethodPost, "/instances/"+url.PathEscape(instanceID)+"/oneshot", "", request, &answer)
	return answer, err
}

// SendMessage sends text into a session as the person's message.
func (b *HTTPSessionBridge) SendMessage(ctx context.Context, sessionID, text string) error {
	return b.do(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+"/send", "", msg.SendMessageRequest{Message: text}, nil)
}

// StopSession ends a session.
func (b *HTTPSessionBridge) StopSession(ctx context.Context, sessionID string) error {
	return b.do(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+"/stop", "", map[string]any{}, nil)
}

// InterruptSession stops a session's running turn. The bridge answers 409
// when the session has no process to interrupt.
func (b *HTTPSessionBridge) InterruptSession(ctx context.Context, sessionID string) error {
	return b.do(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+"/interrupt", "", map[string]any{}, nil)
}

// ArchiveSession moves a session to the chat's Archive.
func (b *HTTPSessionBridge) ArchiveSession(ctx context.Context, sessionID string) error {
	return b.do(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+"/mark-done", "", map[string]bool{"done": true}, nil)
}

// RenameSession sets a session's title.
func (b *HTTPSessionBridge) RenameSession(ctx context.Context, sessionID, displayName string) error {
	return b.do(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+"/rename", "", msg.RenameSessionRequest{DisplayName: displayName}, nil)
}

// SessionState reads a session's state.
func (b *HTTPSessionBridge) SessionState(ctx context.Context, sessionID string) (string, error) {
	var answer struct {
		State string `json:"state"`
	}
	if err := b.do(ctx, http.MethodGet, "/sessions/"+url.PathEscape(sessionID), "", nil, &answer); err != nil {
		return "", err
	}
	return answer.State, nil
}

// ShareFile shares a file into a session through the bridge, which keeps it
// in file-store.
func (b *HTTPSessionBridge) ShareFile(ctx context.Context, sessionID, filename, contentType string, content []byte) error {
	path := "/sessions/" + url.PathEscape(sessionID) + "/files?filename=" + url.QueryEscape(filename)
	request, err := b.request(ctx, http.MethodPost, path, "", bytes.NewReader(content), contentType)
	if err != nil {
		return err
	}
	response, err := b.Client.Do(request)
	if err != nil {
		return fmt.Errorf("llm-bridge-server POST %s: %w", path, err)
	}
	defer response.Body.Close()
	if response.StatusCode/100 != 2 {
		body, _ := io.ReadAll(response.Body)
		return fmt.Errorf("llm-bridge-server POST %s answered %d: %s", path, response.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// StreamSessionEvents reads the session's event stream.
func (b *HTTPSessionBridge) StreamSessionEvents(ctx context.Context, sessionID string, connected func(), deliver func(BridgeEvent) bool) error {
	request, err := b.request(ctx, http.MethodGet, "/sessions/"+url.PathEscape(sessionID)+"/events", "", nil, "")
	if err != nil {
		return err
	}
	request.Header.Set("Accept", "text/event-stream")
	response, err := b.StreamClient.Do(request)
	if err != nil {
		return fmt.Errorf("llm-bridge-server events of %s: %w", sessionID, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		return fmt.Errorf("llm-bridge-server events of %s answered %d: %s", sessionID, response.StatusCode, strings.TrimSpace(string(body)))
	}
	connected()
	return readServerSentEvents(response.Body, deliver)
}

// readServerSentEvents parses a text/event-stream body.
func readServerSentEvents(body io.Reader, deliver func(BridgeEvent) bool) error {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	var eventType string
	var data strings.Builder
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case line == "":
			if data.Len() > 0 {
				if !deliver(BridgeEvent{Type: eventType, Data: json.RawMessage(data.String())}) {
					return nil
				}
			}
			eventType = ""
			data.Reset()
		case strings.HasPrefix(line, ":"):
		case strings.HasPrefix(line, "event:"):
			eventType = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
	}
	return scanner.Err()
}

// chatSessionPurpose is what the chat's New button sends; a voice-started
// chat is an ordinary chat, only begun by voice.
const chatSessionPurpose = "chat"

// bridgePreferences is the part of GET /bridge-prefs the chat reads to pick
// where a new chat starts.
type bridgePreferences struct {
	LastInstanceID string            `json:"last_instance_id"`
	LastHarness    string            `json:"last_harness"`
	LastSession    map[string]string `json:"last_session"`
}

// chatInstanceFor picks the instance a new chat starts on, by the ladder the
// chat itself uses (bridge-ui useNewSessionTarget): the recorded last
// instance if it is still enabled; else an enabled instance of the recorded
// last harness, preferring one that has a last session; else none.
func chatInstanceFor(preferences bridgePreferences, instances []bridgeInstance) (bridgeInstance, bool) {
	if preferences.LastInstanceID != "" {
		for _, instance := range instances {
			if instance.ID == preferences.LastInstanceID && instance.Enabled {
				return instance, true
			}
		}
	}
	if preferences.LastHarness == "" {
		return bridgeInstance{}, false
	}
	var first *bridgeInstance
	for index := range instances {
		instance := instances[index]
		if !instance.Enabled || instance.HarnessType != preferences.LastHarness {
			continue
		}
		if _, used := preferences.LastSession[instance.ID]; used {
			return instance, true
		}
		if first == nil {
			first = &instances[index]
		}
	}
	if first == nil {
		return bridgeInstance{}, false
	}
	return *first, true
}

// CreateChatSession starts a chat session as the person, where the chat's
// New button would. Model, effort, spend ceiling and disabled tools are left
// out, so the bridge pins the harness defaults from bridge-prefs as it does
// for the chat.
func (b *HTTPSessionBridge) CreateChatSession(ctx context.Context, principalID, displayName string) (string, string, error) {
	var preferences bridgePreferences
	if err := b.do(ctx, http.MethodGet, "/bridge-prefs", "", nil, &preferences); err != nil {
		return "", "", err
	}
	instances, err := b.instances(ctx)
	if err != nil {
		return "", "", err
	}
	instance, found := chatInstanceFor(preferences, instances)
	if !found {
		return "", "", fmt.Errorf("bridge-prefs records no enabled last instance (%q) or harness (%q), so a new chat has nowhere to start",
			preferences.LastInstanceID, preferences.LastHarness)
	}
	request := msg.CreateSessionRequest{
		Harness:     msg.Harness(instance.HarnessType),
		InstanceID:  instance.ID,
		DisplayName: displayName,
		PrincipalID: principalID,
		AutoStart:   true,
		Type:        msg.SessionTypeInteractive,
		Purpose:     chatSessionPurpose,
		Origin:      voiceSessionOrigin,
	}
	var answer struct {
		SessionID string `json:"session_id"`
	}
	if err := b.do(ctx, http.MethodPost, "/sessions", principalID, request, &answer); err != nil {
		return "", "", err
	}
	if answer.SessionID == "" {
		return "", "", fmt.Errorf("llm-bridge-server POST /sessions answered with no session_id")
	}
	return answer.SessionID, instance.ID, nil
}

// CheckSessionOwner reads the session as the person: the bridge answers 404
// "session not found" for one that is missing and for one that is someone
// else's.
func (b *HTTPSessionBridge) CheckSessionOwner(ctx context.Context, principalID, sessionID string) error {
	err := b.do(ctx, http.MethodGet, "/sessions/"+url.PathEscape(sessionID), principalID, nil, nil)
	if bridgeAnsweredNotFound(err, bridgeSessionNotFoundBody) {
		return fmt.Errorf("no session %s for %s: %w", sessionID, principalID, ErrTargetNotFound)
	}
	return err
}

// bridgeSignal is the part of msg.Signal this service reads.
type bridgeSignal struct {
	ID        string `json:"id"`
	SessionID string `json:"session_id"`
	Kind      string `json:"kind"`
	RequestID string `json:"request_id"`
	Title     string `json:"title"`
	State     string `json:"state"`
}

// openSignalReadLimit bounds the inbox read that finds one signal; the
// bridge has no route that reads a single signal.
const openSignalReadLimit = 500

// OpenQuestionOf finds the signal in the person's open inbox. The bridge
// narrows GET /signals to the person's own sessions, so a signal of someone
// else's is not found.
func (b *HTTPSessionBridge) OpenQuestionOf(ctx context.Context, principalID, signalID string) (OpenQuestion, error) {
	var open []bridgeSignal
	path := fmt.Sprintf("/signals?state=open&limit=%d", openSignalReadLimit)
	if err := b.do(ctx, http.MethodGet, path, principalID, nil, &open); err != nil {
		return OpenQuestion{}, err
	}
	return openQuestionFrom(open, signalID)
}

// openQuestionFrom finds signalID among open signals and gathers the open
// questions that share its session and request id.
func openQuestionFrom(open []bridgeSignal, signalID string) (OpenQuestion, error) {
	var found *bridgeSignal
	for index := range open {
		if open[index].ID == signalID {
			found = &open[index]
			break
		}
	}
	if found == nil {
		return OpenQuestion{}, fmt.Errorf("no open signal %s: %w", signalID, ErrTargetNotFound)
	}
	if found.Kind != "question" {
		return OpenQuestion{}, fmt.Errorf("signal %s is a %s, and only a question takes an answer: %w", signalID, found.Kind, ErrSignalNotAnswerable)
	}
	question := OpenQuestion{SignalID: found.ID, SessionID: found.SessionID, Title: found.Title, GroupSignalIDs: []string{found.ID}}
	if found.RequestID == "" {
		return question, nil
	}
	for _, sibling := range open {
		if sibling.ID != found.ID && sibling.Kind == "question" && sibling.SessionID == found.SessionID && sibling.RequestID == found.RequestID {
			question.GroupSignalIDs = append(question.GroupSignalIDs, sibling.ID)
		}
	}
	return question, nil
}

// SendMessageAsPerson sends text into a session with the person named, so
// the bridge holds the send to sessions the person owns.
func (b *HTTPSessionBridge) SendMessageAsPerson(ctx context.Context, principalID, sessionID, text string) error {
	err := b.do(ctx, http.MethodPost, "/sessions/"+url.PathEscape(sessionID)+"/send", principalID, msg.SendMessageRequest{Message: text}, nil)
	if bridgeAnsweredNotFound(err, bridgeSessionNotFoundBody) {
		return fmt.Errorf("no session %s for %s: %w", sessionID, principalID, ErrTargetNotFound)
	}
	return err
}

// AnswerSignal posts the answers, keyed by signal id, as the person.
func (b *HTTPSessionBridge) AnswerSignal(ctx context.Context, principalID, signalID string, answers map[string]string) (string, error) {
	var answer struct {
		Status       string `json:"status"`
		DeliveredVia string `json:"delivered_via"`
	}
	err := b.do(ctx, http.MethodPost, "/signals/"+url.PathEscape(signalID)+"/answer", principalID, map[string]any{"answers": answers}, &answer)
	// The bridge answers "session not found" too when the signal's session
	// row is gone.
	if bridgeAnsweredNotFound(err, bridgeSignalNotFoundBody, bridgeSessionNotFoundBody) {
		return "", fmt.Errorf("no signal %s for %s: %w", signalID, principalID, ErrTargetNotFound)
	}
	if bridgeStatusOf(err) == http.StatusConflict {
		return "", fmt.Errorf("%v: %w", err, ErrSignalNotAnswerable)
	}
	return answer.DeliveredVia, err
}
