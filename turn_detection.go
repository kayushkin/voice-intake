package voiceintake

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

// TurnDetector judges, from the sound of a speaker's turn and the silence
// after it, how likely it is that they have finished.
type TurnDetector interface {
	// CompleteProbability takes 16 kHz mono 16-bit PCM that ends with the
	// silence and answers a probability from 0 to 1.
	CompleteProbability(ctx context.Context, pcm []byte) (float64, error)
}

// SpeechServerTurnDetector calls speech-server's Smart Turn model.
type SpeechServerTurnDetector struct {
	baseURL string
	client  *http.Client
}

// NewSpeechServerTurnDetector builds a detector for speech-server at baseURL.
func NewSpeechServerTurnDetector(baseURL string) *SpeechServerTurnDetector {
	return &SpeechServerTurnDetector{baseURL: strings.TrimRight(baseURL, "/"), client: &http.Client{}}
}

// CompleteProbability posts the audio to POST /turn.
func (d *SpeechServerTurnDetector) CompleteProbability(ctx context.Context, pcm []byte) (float64, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, d.baseURL+"/turn", bytes.NewReader(pcm))
	if err != nil {
		return 0, err
	}
	request.Header.Set("Content-Type", "application/octet-stream")
	response, err := d.client.Do(request)
	if err != nil {
		return 0, fmt.Errorf("turn detector: %w", err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<16))
	if err != nil {
		return 0, fmt.Errorf("turn detector: read answer: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("turn detector answered %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
	}
	var answer struct {
		Probability *float64 `json:"turn_complete_probability"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return 0, fmt.Errorf("turn detector: decode answer: %w", err)
	}
	if answer.Probability == nil {
		return 0, fmt.Errorf("turn detector: answer has no turn_complete_probability")
	}
	return *answer.Probability, nil
}

// What ended a segment of a streamed recording.
const (
	// TurnEndDetector: the turn detector judged the speaker had finished.
	TurnEndDetector = "detector"
	// TurnEndSilence: the silence after the speech lasted long enough.
	TurnEndSilence = "silence"
	// TurnEndStop: the microphone stopped.
	TurnEndStop = "stop"
)

const (
	// turnContextLimit is the most audio sent to the turn detector, which
	// reads only the last 8 seconds.
	turnContextLimit = 8 * time.Second
	// turnCheckLimit bounds one judgment. A slower one is worth nothing:
	// endpoint_silence_ms has ended the segment by then.
	turnCheckLimit = 2 * time.Second
	// partialTranscriptLimit is the most audio one partial transcript
	// covers: past it, only the latest speech is shown.
	partialTranscriptLimit = 30 * time.Second
)

// clearlyUnfinishedProbability is the score below which the speaker is taken
// to be in the middle of a thought. On recorded requests (2026-12-28) phrases
// broken off in the middle scored 0.01 to 0.06, and finished ones the model
// doubted 0.15 to 0.55, so a score between this and turn_complete_threshold
// says nothing, and the plain silence rule holds.
const clearlyUnfinishedProbability = 0.1

// pauseInSpeech is one silence inside an open segment, from the last speech
// heard. It ends when speech resumes or the segment ends.
type pauseInSpeech struct {
	// speechEndSample is where the speech before the pause ended, and what
	// tells one pause from the next.
	speechEndSample int
	// nextCheck is the silence after which the detector is asked next.
	nextCheck time.Duration
	checking  bool
	// judged is set once the detector answered for this pause, with its
	// latest probability.
	judged      bool
	probability float64
	// transcription was started at the pause, so that the words are ready
	// if the segment ends here.
	transcription *earlyTranscription
}

// earlyTranscription is a transcription of [startSample, endSample) started
// before it was known that the segment ends there.
type earlyTranscription struct {
	startSample, endSample int
	finished               chan struct{}
	// Written before finished is closed.
	transcript                   Transcript
	err                          error
	startedAtMs, transcribedAtMs int64
}

// considerPause acts on the silence after speech, on every chunk of audio.
// From turn_check_silence_ms on it asks the turn detector whether the
// speaker has finished and transcribes what they have said, both beside the
// stream. Yes ends the segment at once; a clear no lets the pause run to
// maximum_turn_silence_ms, asking again on the way. Until the detector has
// answered, when it is unsure, and whenever it fails, the plain rule holds: the
// segment ends after options.Silence. The caller holds stream.mutex.
func (stream *audioStream) considerPause() {
	if stream.options.Silence <= 0 || stream.endpointer == nil {
		return
	}
	startSample, speechEndSample, silence, paused := stream.endpointer.pause()
	if !paused {
		stream.speechResumed()
		return
	}
	if stream.pause == nil || stream.pause.speechEndSample != speechEndSample {
		stream.speechResumed()
		stream.pause = &pauseInSpeech{speechEndSample: speechEndSample, nextCheck: stream.options.TurnCheckSilence}
	}
	pause := stream.pause
	limit := stream.options.Silence
	if pause.judged && pause.probability < clearlyUnfinishedProbability {
		limit = stream.options.MaximumTurnSilence
	}
	if silence >= limit {
		stream.act(stream.endpointer.close(endpointerEvent{}), TurnEndSilence)
		return
	}
	if stream.turnDetector == nil || silence < pause.nextCheck || pause.checking || !stream.endpointer.longEnough() ||
		weakSpeechReason(stream.speechStrength(startSample, speechEndSample), stream.options.MinimumSegmentMeanSpeechProbability) != "" {
		return
	}
	if pause.transcription == nil {
		pause.transcription = stream.transcribeEarly(startSample, speechEndSample)
	}
	pause.checking = true
	pause.nextCheck = silence + stream.options.TurnCheckSilence
	fromSample := max(0, startSample-segmentPaddingSamples, len(stream.heardPCM)/2-int(turnContextLimit.Milliseconds())*segmentAudioSampleRate/1000)
	// Not counted in stream.pending: once the microphone has stopped, the
	// judgment changes nothing, and nothing may wait for it.
	go stream.judgePause(pause, append([]byte(nil), stream.heardPCM[fromSample*2:]...))
}

// speechResumed forgets the pause: the speaker went on, or the segment
// ended. The words transcribed at a pause the speaker went on from are the
// words so far, so they are shown as such. The caller holds stream.mutex.
func (stream *audioStream) speechResumed() {
	pause := stream.pause
	stream.pause = nil
	if pause == nil || pause.transcription == nil || !stream.endpointer.speechInProgress() {
		return
	}
	early, index := pause.transcription, stream.nextSegmentIndex
	go func() {
		<-early.finished
		if early.err == nil {
			stream.publishPartialTranscript(index, early.endSample, early.transcript)
		}
	}()
}

// judgePause asks the turn detector about one pause and ends the segment
// when it says the speaker has finished and they are still silent.
func (stream *audioStream) judgePause(pause *pauseInSpeech, pcm []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), turnCheckLimit)
	defer cancel()
	probability, err := stream.turnDetector.CompleteProbability(ctx, pcm)
	stream.mutex.Lock()
	defer stream.mutex.Unlock()
	pause.checking = false
	if err != nil {
		if !stream.turnDetectorFailed {
			// Said once a recording: the segments still end, by silence alone.
			stream.turnDetectorFailed = true
			log.Printf("[stream] ERROR %s: %v; segments end after %s of silence", stream.utterance.UtteranceID, err, stream.options.Silence)
		}
		return
	}
	pause.judged, pause.probability = true, probability
	if stream.pause != pause || stream.stopped || probability < stream.options.TurnCompleteThreshold {
		return
	}
	stream.act(stream.endpointer.close(endpointerEvent{}), TurnEndDetector)
	stream.run.speechHeard(stream.endpointer.speechInProgress())
}

// transcribeEarly starts transcribing speech whose end is not settled yet.
// The caller holds stream.mutex.
func (stream *audioStream) transcribeEarly(startSample, endSample int) *earlyTranscription {
	early := &earlyTranscription{startSample: startSample, endSample: endSample, finished: make(chan struct{})}
	wav := stream.cutSegment(startSample, endSample)
	now := stream.run.dispatcher.now
	go func() {
		defer close(early.finished)
		ctx, cancel := context.WithTimeout(context.Background(), segmentTranscriptionLimit)
		defer cancel()
		early.startedAtMs = now().UnixMilli()
		early.transcript, early.err = stream.transcriber.Transcribe(ctx, wav)
		early.transcribedAtMs = now().UnixMilli()
	}()
	return early
}

// considerPartialTranscript transcribes the speech so far, beside the
// stream, once partial_transcript_interval_ms of audio has passed since the
// last time, and shows the words. One runs at a time, and each waits at
// least four times as long as the one before took, so that partial
// transcripts never keep the transcriber from the words that count. The
// caller holds stream.mutex.
func (stream *audioStream) considerPartialTranscript() {
	if stream.options.PartialTranscriptInterval <= 0 || stream.partialRunning || stream.partialsFailed ||
		stream.endpointer == nil || !stream.endpointer.hearing || !stream.endpointer.longEnough() {
		return
	}
	endSample := len(stream.heardPCM) / 2
	startSample := stream.endpointer.startWindow * stream.windowSamples
	since := time.Duration(endSample-max(startSample, stream.partialEndSample)) * time.Second / segmentAudioSampleRate
	if since < max(stream.options.PartialTranscriptInterval, 4*stream.partialTook) {
		return
	}
	stream.partialRunning = true
	stream.partialEndSample = endSample
	fromSample := max(startSample, endSample-int(partialTranscriptLimit.Seconds())*segmentAudioSampleRate)
	wav := stream.cutSegment(fromSample, endSample)
	index := stream.nextSegmentIndex
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), segmentTranscriptionLimit)
		defer cancel()
		started := time.Now()
		transcript, err := stream.partialTranscriber.Transcribe(ctx, wav)
		stream.mutex.Lock()
		stream.partialRunning = false
		stream.partialTook = time.Since(started)
		if err != nil {
			stream.partialsFailed = true
		}
		stream.mutex.Unlock()
		if err != nil {
			log.Printf("[stream] ERROR %s: partial transcript: %v; no more are sent for this recording", stream.utterance.UtteranceID, err)
			return
		}
		stream.publishPartialTranscript(index, endSample, transcript)
	}()
}

// publishPartialTranscript shows the words heard up to endSample of segment
// index, unless the segment has been cut or later words were shown.
func (stream *audioStream) publishPartialTranscript(index, endSample int, transcript Transcript) {
	text := spokenText(transcript.Text)
	stream.mutex.Lock()
	defer stream.mutex.Unlock()
	if text == "" || stream.stopped || stream.nextSegmentIndex != index || endSample < stream.partialShownEndSample {
		return
	}
	stream.partialShownEndSample = endSample
	stream.run.hub.publishPartial(eventPartialTranscript, map[string]any{"index": index, "text": text})
}
