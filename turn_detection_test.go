package voiceintake

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeTurnDetector answers every pause with the same probability or error,
// after delay.
type fakeTurnDetector struct {
	mutex       sync.Mutex
	probability float64
	failure     error
	delay       time.Duration
	asked       []int
}

func (d *fakeTurnDetector) CompleteProbability(ctx context.Context, pcm []byte) (float64, error) {
	time.Sleep(d.delay)
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.asked = append(d.asked, len(pcm)/streamBytesPerMillisecond)
	return d.probability, d.failure
}

func (d *fakeTurnDetector) timesAsked() int {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return len(d.asked)
}

// slowEnough is the pacing of a chunk in these tests: long enough for the
// fakes to answer a pause before the next chunk brings more silence.
const slowEnough = 40 * time.Millisecond

func (h *harness) streamPaced(utteranceID string, offset int, pcm []byte) int {
	h.t.Helper()
	const chunk = 6400
	for start := 0; start < len(pcm); start += chunk {
		end := min(len(pcm), start+chunk)
		if status, answer := h.postStream(utteranceID, offset+start, pcm[start:end]); status != http.StatusOK {
			h.t.Fatalf("audio-stream at %d = %d %v", offset+start, status, answer)
		}
		time.Sleep(slowEnough)
	}
	return offset + len(pcm)
}

func (h *harness) segmentsOf(utteranceID string) []map[string]any {
	h.t.Helper()
	_, record := h.call("GET", "/api/voice/utterances/"+utteranceID, nil, testPrincipal)
	var segments []map[string]any
	for _, segment := range record["segments"].([]any) {
		segments = append(segments, segment.(map[string]any))
	}
	return segments
}

func (h *harness) waitForSegments(utteranceID string, count int) []map[string]any {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		segments := h.segmentsOf(utteranceID)
		if len(segments) >= count {
			return segments
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("segments = %v, want %d", segments, count)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

var turnDetectionEnvironment = map[string]string{"VOICE_INTAKE_ENDPOINT_SILENCE_MS": "600", "VOICE_INTAKE_TURN_CHECK_SILENCE_MS": "200",
	"VOICE_INTAKE_MAXIMUM_TURN_SILENCE_MS": "1200", "VOICE_INTAKE_CONTINUATION_WINDOW_MS": "8000"}

func TestAFinishedTurnEndsTheSegmentBeforeTheSilenceHasPassed(t *testing.T) {
	h, queue := newStreamingHarness(t, turnDetectionEnvironment, "what's the weather like")
	turns := &fakeTurnDetector{probability: 0.97}
	h.dispatcher.SetTurnDetector(turns)
	utteranceID := h.createStreamingUtterance("turn-1", "quick", "endpoint")
	// 400 ms of silence, less than the 600 that would end it alone.
	h.streamPaced(utteranceID, 0, pcmOf(audioPart{true, 1000}, audioPart{false, 400}))
	segment := h.waitForSegments(utteranceID, 1)[0]
	if segment["turn_end"] != TurnEndDetector || segment["turn_complete_probability"] != 0.97 || segment["text"] != "what's the weather like" {
		t.Fatalf("segment = %v", segment)
	}
	h.stop(utteranceID, StopReasonUser)
	transcripts := eventsNamed(h.followUntilDone(utteranceID), eventTranscript)
	if len(transcripts) != 1 || transcripts[0].data["turn_end"] != TurnEndDetector || transcripts[0].data["turn_complete_probability"] != 0.97 {
		t.Fatalf("transcript events = %v", transcripts)
	}
	// The words transcribed at the pause are the segment's: no second call.
	if queue.callCount() != 1 {
		t.Fatalf("transcriber calls = %d, want 1", queue.callCount())
	}
}

func TestAnUnfinishedTurnSurvivesAPauseAndEndsAtTheLongestSilence(t *testing.T) {
	h, _ := newStreamingHarness(t, turnDetectionEnvironment, "can you book", "can you book a table for two")
	h.dispatcher.SetTurnDetector(&fakeTurnDetector{probability: 0.05})
	utteranceID := h.createStreamingUtterance("turn-2", "quick", "endpoint")
	// The 800 ms pause is past the plain silence rule, not past the limit.
	offset := h.streamPaced(utteranceID, 0, pcmOf(audioPart{true, 800}, audioPart{false, 800}, audioPart{true, 800}))
	if segments := h.segmentsOf(utteranceID); len(segments) != 0 {
		t.Fatalf("segments at the pause = %v, want none", segments)
	}
	h.streamPaced(utteranceID, offset, pcmOf(audioPart{false, 1400}))
	segment := h.waitForSegments(utteranceID, 1)[0]
	if segment["turn_end"] != TurnEndSilence || segment["turn_complete_probability"] != 0.05 || segment["text"] != "can you book a table for two" {
		t.Fatalf("segment = %v", segment)
	}
	if start, end := segment["detected_speech_start_offset_ms"].(float64), segment["detected_speech_end_offset_ms"].(float64); start > 40 || end < 2380 || end > 2440 {
		t.Fatalf("speech ran %v to %v ms, want the whole of it, 0 to about 2400", start, end)
	}
	h.stop(utteranceID, StopReasonUser)
	h.followUntilDone(utteranceID)
}

func TestAnUnsureTurnDetectorLeavesThePlainSilenceRule(t *testing.T) {
	h, _ := newStreamingHarness(t, turnDetectionEnvironment, "hey what's up")
	h.dispatcher.SetTurnDetector(&fakeTurnDetector{probability: 0.2})
	utteranceID := h.createStreamingUtterance("turn-unsure", "quick", "endpoint")
	// Past the 600 ms rule, well short of the longest silence, 1200.
	h.streamPaced(utteranceID, 0, pcmOf(audioPart{true, 1000}, audioPart{false, 800}))
	segment := h.waitForSegments(utteranceID, 1)[0]
	if segment["turn_end"] != TurnEndSilence || segment["turn_complete_probability"] != 0.2 {
		t.Fatalf("segment = %v", segment)
	}
	h.stop(utteranceID, StopReasonUser)
	h.followUntilDone(utteranceID)
}

func TestAFailingOrSlowTurnDetectorLeavesThePlainSilenceRule(t *testing.T) {
	for name, turns := range map[string]*fakeTurnDetector{
		"failing": {failure: errors.New("no model")},
		"slow":    {probability: 0.1, delay: 3 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h, _ := newStreamingHarness(t, turnDetectionEnvironment, "what's the weather like", "what's the weather like")
			h.dispatcher.SetTurnDetector(turns)
			utteranceID := h.createStreamingUtterance("turn-3", "quick", "endpoint")
			h.streamPaced(utteranceID, 0, pcmOf(audioPart{true, 1000}, audioPart{false, 800}))
			segment := h.waitForSegments(utteranceID, 1)[0]
			if segment["turn_end"] != TurnEndSilence || segment["turn_complete_probability"] != nil || segment["text"] != "what's the weather like" {
				t.Fatalf("segment = %v", segment)
			}
			started := time.Now()
			h.stop(utteranceID, StopReasonUser)
			h.followUntilDone(utteranceID)
			if waited := time.Since(started); waited > 1500*time.Millisecond {
				t.Fatalf("done came %s after stop: the utterance waited for the turn detector", waited)
			}
		})
	}
}

func TestAZeroThresholdNeverAsksTheTurnDetector(t *testing.T) {
	environment := map[string]string{"VOICE_INTAKE_TURN_COMPLETE_THRESHOLD": "0", "VOICE_INTAKE_ENDPOINT_SILENCE_MS": "300"}
	h, _ := newStreamingHarness(t, environment, "hello")
	turns := &fakeTurnDetector{probability: 1}
	h.dispatcher.SetTurnDetector(turns)
	utteranceID := h.createStreamingUtterance("turn-4", "quick", "endpoint")
	h.streamPaced(utteranceID, 0, pcmOf(audioPart{true, 600}, audioPart{false, 500}))
	h.stop(utteranceID, StopReasonUser)
	h.followUntilDone(utteranceID)
	if asked := turns.timesAsked(); asked != 0 {
		t.Fatalf("the turn detector was asked %d times", asked)
	}
}

func TestPartialTranscriptsShowTheWordsSoFarToALiveFollowerOnly(t *testing.T) {
	environment := map[string]string{"VOICE_INTAKE_PARTIAL_TRANSCRIPT_INTERVAL_MS": "400", "VOICE_INTAKE_ENDPOINT_SILENCE_MS": "300", "VOICE_INTAKE_TURN_COMPLETE_THRESHOLD": "0"}
	h, _ := newStreamingHarness(t, environment, "what's", "what's the weather", "what's the weather like", "what's the weather like")
	utteranceID := h.createStreamingUtterance("partial-1", "quick", "endpoint")
	live := make(chan []receivedEvent, 1)
	go func() { live <- h.followUntilDone(utteranceID) }()
	h.streamPaced(utteranceID, 0, pcmOf(audioPart{true, 1000}, audioPart{false, 500}))
	h.stop(utteranceID, StopReasonUser)
	partials := eventsNamed(<-live, eventPartialTranscript)
	if len(partials) == 0 || partials[0].data["text"] != "what's" || partials[0].data["index"] != float64(0) {
		t.Fatalf("partial transcripts = %v", partials)
	}
	if late := eventsNamed(h.followUntilDone(utteranceID), eventPartialTranscript); len(late) != 0 {
		t.Fatalf("a late follower got partial transcripts: %v", late)
	}
}

func TestDictationSendsItsWordsNowhereAndKeepsListening(t *testing.T) {
	environment := map[string]string{"VOICE_INTAKE_ENDPOINT_SILENCE_MS": "300", "VOICE_INTAKE_CONTINUATION_WINDOW_MS": "600", "VOICE_INTAKE_POOL_SIZE": "1",
		"VOICE_INTAKE_MAXIMUM_QUICK_SEGMENTS": "1"}
	h, _ := newStreamingHarness(t, environment, "first thought", "second thought")
	status, answer := h.call("POST", "/api/voice/utterances", map[string]any{"client_utterance_id": "dictation-1", "mode": "long", "strategy": "endpoint",
		"trigger": "dash", "speech_started_at_ms": time.Now().UnixMilli(), "audio_streaming": true, "audio_format": StreamAudioFormat,
		"target": map[string]any{"kind": TargetTranscriptOnly}}, testPrincipal)
	if status != http.StatusCreated {
		t.Fatalf("create = %d %v", status, answer)
	}
	utteranceID := answer["utterance_id"].(string)
	h.streamAll(utteranceID, pcmOf(audioPart{true, 600}, audioPart{false, 1500}, audioPart{true, 600}, audioPart{false, 1000}))
	h.stop(utteranceID, StopReasonUser)
	events := h.followUntilDone(utteranceID)
	transcripts := eventsNamed(events, eventTranscript)
	if len(transcripts) != 2 || transcripts[0].data["text"] != "first thought" || transcripts[1].data["text"] != "second thought" {
		t.Fatalf("transcripts = %v", transcripts)
	}
	if stops := eventsNamed(events, eventStopRecording); len(stops) != 0 {
		t.Fatalf("dictation was told to stop: %v", stops)
	}
	h.pool.WaitForFills()
	if created, _, _, _ := h.bridge.snapshot(); len(created) != 0 {
		t.Fatalf("sessions created = %v, want none", created)
	}
	if asked := h.judge.askedTexts(); len(asked) != 0 {
		t.Fatalf("the addressee check was asked %v", asked)
	}
	if status, _ := h.call("POST", "/api/voice/utterances", map[string]any{"client_utterance_id": "dictation-2", "mode": "long", "strategy": "endpoint",
		"trigger": "dash", "speech_started_at_ms": 1, "target": map[string]any{"kind": TargetTranscriptOnly}, "confirm_before_send": true}, testPrincipal); status != http.StatusBadRequest {
		t.Fatalf("dictation with confirm_before_send = %d, want 400", status)
	}
}

func TestUltraIsAskedForByDepthOrByTheWords(t *testing.T) {
	environment := map[string]string{"VOICE_INTAKE_ULTRA_MODEL": "strongest", "VOICE_INTAKE_ULTRA_INSTANCE_ID": "ultra-instance", "VOICE_INTAKE_DEFAULT_SERVICE_TIER": "priority"}
	for name, body := range map[string]map[string]any{
		"depth": {"depth": DepthUltra, "text": "why is the sky blue"},
		"words": {"text": "Ultra, why is the sky blue?"},
		"quick": {"text": "how long is an ultra marathon"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, environment)
			create := map[string]any{"client_utterance_id": "ultra", "mode": "quick", "strategy": "endpoint", "trigger": "app", "speech_started_at_ms": time.Now().UnixMilli()}
			if body["depth"] != nil {
				create["depth"] = body["depth"]
			}
			status, answer := h.call("POST", "/api/voice/utterances", create, testPrincipal)
			if status != http.StatusCreated {
				t.Fatalf("create = %d %v", status, answer)
			}
			utteranceID := answer["utterance_id"].(string)
			h.call("POST", "/api/voice/utterances/"+utteranceID+"/segments", map[string]any{"index": 0, "text": body["text"], "speech_ended_at_ms": time.Now().UnixMilli()}, testPrincipal)
			h.call("POST", "/api/voice/utterances/"+utteranceID+"/finish", map[string]any{"ended_at_ms": time.Now().UnixMilli()}, testPrincipal)
			h.followUntilDone(utteranceID)
			created, _, _, _ := h.bridge.snapshot()
			if len(created) != 1 {
				t.Fatalf("sessions = %+v", created)
			}
			ultra := created[0].Effort == "ultra" && created[0].Model == "strongest" && created[0].InstanceID == "ultra-instance" && created[0].ServiceTier == ""
			if quick := created[0].Effort == "low" && created[0].ServiceTier == "priority"; (name == "quick") != quick || (name != "quick") != ultra {
				t.Fatalf("session = %+v", created[0])
			}
		})
	}
	h := newHarness(t, nil)
	if status, _ := h.call("POST", "/api/voice/utterances", map[string]any{"client_utterance_id": "ultra-2", "mode": "quick", "strategy": "endpoint",
		"trigger": "app", "speech_started_at_ms": 1, "depth": DepthUltra, "target": map[string]any{"kind": TargetNewSession}}, testPrincipal); status != http.StatusBadRequest {
		t.Fatalf("ultra on a new chat = %d, want 400", status)
	}
}

func TestReplyDeltasAreTimedAndAnInterruptedTurnsAreDropped(t *testing.T) {
	h, _ := newStreamingHarness(t, map[string]string{"VOICE_INTAKE_ENDPOINT_SILENCE_MS": "300", "VOICE_INTAKE_TURN_COMPLETE_THRESHOLD": "0"}, "what's the weather", "in São Paulo")
	h.bridge.deltasOnly = true
	h.bridge.resultWait = 400 * time.Millisecond
	utteranceID := h.createStreamingUtterance("deltas-1", "quick", "endpoint")
	h.streamPaced(utteranceID, 0, pcmOf(audioPart{true, 600}, audioPart{false, 400}, audioPart{true, 600}, audioPart{false, 400}))
	h.stop(utteranceID, StopReasonUser)
	written := ""
	for _, event := range eventsNamed(h.followUntilDone(utteranceID), eventSessionEvent) {
		inner := event.data["event"].(map[string]any)
		if inner["type"] != "stream" {
			continue
		}
		if text, ok := inner["stream"].(map[string]any)["delta"].(map[string]any)["text"].(string); ok {
			written += text + "|"
		}
	}
	if !strings.HasSuffix(written, "answer |to in São Paulo|") || strings.Count(written, "in São Paulo") != 1 {
		t.Fatalf("reply deltas passed on = %q", written)
	}
	_, record := h.call("GET", "/api/voice/utterances/"+utteranceID, nil, testPrincipal)
	session := record["sessions"].([]any)[0].(map[string]any)
	followUps := session["follow_ups"].([]any)
	if len(followUps) != 1 || followUps[0].(map[string]any)["first_text_at_ms"] == nil || followUps[0].(map[string]any)["first_block_at_ms"] != nil {
		t.Fatalf("follow-ups = %v, want first text and no first block", followUps)
	}
	if session["first_text_at_ms"] == nil || session["first_block_at_ms"] != nil {
		t.Fatalf("session = %v, want first text and no first block", session)
	}
}

func TestTheBackupTranscriberAnswersForALateOrFailingOne(t *testing.T) {
	answering := func(text string, delay time.Duration) *queueTranscriber {
		return &queueTranscriber{texts: []string{text}, delay: delay}
	}
	cases := []struct {
		name          string
		first, backup *queueTranscriber
		text, by      string
		backupCalls   int
	}{
		{"in time", answering("first", 0), answering("backup", 0), "first", "one", 0},
		{"late", answering("first", 5*time.Second), answering("backup", 0), "backup", "two", 1},
		{"failing", &queueTranscriber{}, answering("backup", 0), "backup", "two", 1},
		{"late but before the backup", answering("first", 100*time.Millisecond), answering("backup", 500*time.Millisecond), "first", "one", 0},
	}
	for _, c := range cases {
		transcriber, err := Transcribers{"one": c.first, "two": c.backup}.WithBackup("one", "two", 50*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		transcript, err := transcriber.Transcribe(context.Background(), nil)
		if err != nil || transcript.Text != c.text || transcript.TranscribedBy != c.by || c.backup.callCount() != c.backupCalls {
			t.Errorf("%s: %+v by %q, backup calls %d, error %v", c.name, transcript, transcript.TranscribedBy, c.backup.callCount(), err)
		}
		if withoutBackup(transcriber) != SpeechTranscriber(c.first) {
			t.Errorf("%s: withoutBackup is not the first transcriber", c.name)
		}
	}
	both, _ := Transcribers{"one": &queueTranscriber{}, "two": &queueTranscriber{}}.WithBackup("one", "two", time.Second)
	if _, err := both.Transcribe(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "one:") || !strings.Contains(err.Error(), "two:") {
		t.Errorf("both failing = %v, want both failures named", err)
	}
	if _, err := (Transcribers{"one": &queueTranscriber{}}).WithBackup("one", "missing", 0); err == nil {
		t.Error("a backup nobody has was accepted")
	}
}

func TestTheRegularPoolCheckReplacesAStoppedSession(t *testing.T) {
	h := newHarness(t, map[string]string{"VOICE_INTAKE_POOL_SIZE": "1"})
	h.pool.Fill(testPrincipal)
	h.pool.WaitForFills()
	_, ids, _, _ := h.bridge.snapshot()
	h.bridge.mutex.Lock()
	h.bridge.states[ids[0]] = "aborted"
	h.bridge.mutex.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.pool.CheckRegularly(ctx, 20*time.Millisecond)
	deadline := time.Now().Add(3 * time.Second)
	for {
		h.pool.mutex.Lock()
		waiting := append([]PooledSession(nil), h.pool.waiting[testPrincipal]...)
		h.pool.mutex.Unlock()
		if len(waiting) == 1 && waiting[0].SessionID != ids[0] {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiting = %+v, want one new session", waiting)
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if _, ids, _, stopped := h.bridge.snapshot(); len(ids) != 2 || len(stopped) != 1 {
		t.Fatalf("sessions %v stopped %v, want one replaced once", ids, stopped)
	}
}

// sleepingTranscriber is a transcriber that counts how often it is woken.
type sleepingTranscriber struct {
	queueTranscriber
	woken chan string
	name  string
}

func (s *sleepingTranscriber) WakeUp(context.Context) error {
	s.woken <- s.name
	return nil
}

func TestARecordingsStartWakesTheTranscribersAndTheTurnDetector(t *testing.T) {
	woken := make(chan string, 4)
	first := &sleepingTranscriber{woken: woken, name: "first"}
	backup := &sleepingTranscriber{woken: woken, name: "backup"}
	transcriber, err := Transcribers{"one": first, "two": backup}.WithBackup("one", "two", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	wakeSpeechService("one", transcriber)
	names := []string{<-woken, <-woken}
	sort.Strings(names)
	if names[0] != "backup" || names[1] != "first" {
		t.Fatalf("woken = %v, want both once", names)
	}

	// Through the HTTP API: a second of silence reaches the service before
	// any audio of the person's does.
	h, _ := newStreamingHarness(t, turnDetectionEnvironment, "unused")
	turnServer := make(chan int, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		turnServer <- len(body)
		_, _ = w.Write([]byte(`{"turn_complete_probability":0.5}`))
	}))
	t.Cleanup(server.Close)
	h.dispatcher.SetTurnDetector(NewSpeechServerTurnDetector(server.URL))
	utteranceID := h.createStreamingUtterance("wake-1", "quick", "endpoint")
	select {
	case size := <-turnServer:
		if size != segmentAudioSampleRate*2 {
			t.Fatalf("woken with %d bytes, want a second of silence", size)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the turn detector was not woken when the recording started")
	}
	h.stop(utteranceID, StopReasonUser)
}
