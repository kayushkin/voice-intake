package voiceintake

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"
)

// StreamAudioFormat is the one audio_format a streaming utterance may name.
const StreamAudioFormat = "pcm_s16le_16000_mono"

// streamBytesPerMillisecond is 16 kHz × 2 bytes.
const streamBytesPerMillisecond = segmentAudioSampleRate * segmentAudioBitsPerSample / 8 / 1000

// segmentPadding is the audio kept on each side of the detected speech when a
// segment is cut for transcription: the detector's edges are a window or two
// inside the first and last sounds.
const segmentPadding = 200 * time.Millisecond

const segmentPaddingSamples = int(segmentPadding/time.Millisecond) * segmentAudioSampleRate / 1000

// Stop reasons. The phone stops for its own reasons (user, reply_playing,
// max_duration) or because this service told it to with stop_recording,
// whose reasons it sends back.
const (
	StopReasonUser                     = "user"
	StopReasonReplyPlaying             = "reply_playing"
	StopReasonMaximumDuration          = "max_duration"
	StopReasonContinuationWindowClosed = "continuation_window_closed"
	StopReasonNoSpeech                 = "no_speech"
	// StopReasonSegmentLimit: a quick recording has sent as many segments
	// as maximum_quick_segments allows.
	StopReasonSegmentLimit = "segment_limit"
	// StopReasonNotForAssistant: the addressee check judged the words were
	// not meant for the assistant.
	StopReasonNotForAssistant = "not_for_assistant"
	// StopReasonStopRecordingUnanswered is this service's own: the phone
	// did not stop within stopRecordingGrace of being told to, so the
	// service stopped taking its audio.
	StopReasonStopRecordingUnanswered = "stop_recording_unanswered"
	// StopReasonAudioStoppedArriving is this service's own too: the phone
	// sent no audio for streamIdleLimit and never posted stop.
	StopReasonAudioStoppedArriving = "audio_stopped_arriving"
)

// stopRecordingGrace is how long the phone has to post stop after
// stop_recording before this service stops listening by itself. A phone
// that never got the event must not leave the microphone's audio arriving
// here until its own longest recording ends.
var stopRecordingGrace = 10 * time.Second

// streamIdleLimit is how long a live stream may go without a chunk of audio
// before this service ends it. The phone sends a chunk every 200 ms or so;
// one that lost its network or its process sends nothing more, and nothing
// else would finish its utterance, since a streamed recording ends only by
// its stop.
var streamIdleLimit = 20 * time.Second

// stopReasons are every reason POST …/stop takes.
var stopReasons = map[string]bool{StopReasonUser: true, StopReasonReplyPlaying: true, StopReasonMaximumDuration: true,
	StopReasonContinuationWindowClosed: true, StopReasonNoSpeech: true, StopReasonSegmentLimit: true, StopReasonNotForAssistant: true}

// Errors of AppendStreamAudio.
var (
	ErrNotStreaming  = errors.New("the utterance does not stream its audio")
	ErrStreamStopped = errors.New("the utterance's microphone has stopped")
)

// StreamOffsetAheadError is an audio chunk whose offset is past the bytes
// received: the phone resends from ExpectedOffsetBytes.
type StreamOffsetAheadError struct{ ExpectedOffsetBytes int64 }

func (e StreamOffsetAheadError) Error() string {
	return fmt.Sprintf("offset is past the %d bytes received", e.ExpectedOffsetBytes)
}

// StreamOptions is how one streamed recording is listened to.
type StreamOptions struct {
	// Silence ends a segment; zero ends segments only at stop (long mode,
	// manual strategy).
	Silence time.Duration
	// TurnCompleteThreshold is the probability from which the turn
	// detector's word ends a segment before Silence has passed; zero does
	// not ask it. It is asked after TurnCheckSilence of silence and every
	// TurnCheckSilence after that, and while it says the speaker has not
	// finished the segment stays open for up to MaximumTurnSilence.
	TurnCompleteThreshold float64
	TurnCheckSilence      time.Duration
	MaximumTurnSilence    time.Duration
	// PartialTranscriptInterval is how often the words so far are
	// transcribed and shown while the person speaks; zero shows none.
	PartialTranscriptInterval time.Duration
	NoSpeechTimeout           time.Duration
	MaximumRecording          time.Duration
	// ContinuationWindow tells the recording to stop this long after its
	// last speech; zero keeps it listening until the person stops it.
	ContinuationWindow time.Duration
	TranscriberName    string
	// BackupTranscriberName is asked too when TranscriberName fails or has
	// not answered within BackupTranscriberDelay; empty is none.
	BackupTranscriberName  string
	BackupTranscriberDelay time.Duration
	// MaximumSegments tells a recording that ends segments at pauses to
	// stop once it has cut this many that were not too weak to count; zero
	// is no limit.
	MaximumSegments int
	// HighPassCutoffHertz filters the audio the detector and the transcriber
	// hear; zero leaves it as recorded.
	HighPassCutoffHertz int
	// MinimumSegmentMeanSpeechProbability keeps a segment the detector
	// barely heard as speech with no words, untranscribed; zero keeps none
	// back.
	MinimumSegmentMeanSpeechProbability float64
	// Replay streams do not share the assembled recording into sessions.
	Replay bool
}

// StreamOptionsFor picks the silence for the utterance's mode and strategy.
func StreamOptionsFor(utterance Utterance, settings StreamSettings) StreamOptions {
	options := StreamOptions{NoSpeechTimeout: settings.NoSpeechTimeout, MaximumRecording: settings.MaximumRecording,
		ContinuationWindow: settings.ContinuationWindow, TranscriberName: settings.Transcriber, PartialTranscriptInterval: settings.PartialTranscriptInterval,
		BackupTranscriberName: settings.BackupTranscriber, BackupTranscriberDelay: settings.BackupTranscriberDelay,
		HighPassCutoffHertz: settings.HighPassCutoffHertz, MinimumSegmentMeanSpeechProbability: settings.MinimumSegmentMeanSpeechProbability}
	// Dictation is long, but its words are wanted as they are said: each
	// thought is a segment, and only the person ends the recording.
	dictation := utterance.Target.Kind == TargetTranscriptOnly && utterance.Mode == "long"
	switch {
	case (utterance.Mode == "long" && !dictation) || utterance.Strategy == "manual":
	case utterance.Strategy == "eager":
		options.Silence = settings.EagerSilence
	default:
		options.Silence = settings.EndpointSilence
		options.TurnCompleteThreshold = settings.TurnCompleteThreshold
		options.TurnCheckSilence = settings.TurnCheckSilence
		options.MaximumTurnSilence = settings.MaximumTurnSilence
	}
	switch {
	case dictation:
		options.ContinuationWindow = 0
	case options.Silence > 0:
		options.MaximumSegments = settings.MaximumQuickSegments
	}
	return options
}

// audioStream is the live state of one streamed recording.
type audioStream struct {
	run         *utteranceRun
	utterance   Utterance
	options     StreamOptions
	transcriber SpeechTranscriber
	// partialTranscriber never waits for the backup: a late partial
	// transcript is worth nothing.
	partialTranscriber SpeechTranscriber
	detector           SpeechDetector
	// turnDetector is nil when none is set or the options do not ask for it.
	turnDetector TurnDetector

	mutex sync.Mutex
	// pcm is the audio as recorded, which is shared into sessions;
	// heardPCM is what the detector and the transcriber hear: pcm through
	// the high-pass filter, or pcm itself when there is none.
	pcm      []byte
	heardPCM []byte
	highPass *highPassFilter
	// probabilities holds every window's speech probability, by window.
	probabilities    []float64
	endpointer       *endpointer
	windowSamples    int
	nextSegmentIndex int
	// heardSegments counts the segments cut that were not too weak to
	// count as speech, and lastSpeechEndSample is where the last of them
	// ended: the no-speech timeout, the continuation window and the limit
	// of segments all leave weakly heard noise out.
	heardSegments       int
	lastSpeechEndSample int
	stopRecordingSent   bool
	stopRecording       chan struct{}
	stopped             bool
	pending             sync.WaitGroup
	// pause is the silence now running inside an open segment, if any.
	pause              *pauseInSpeech
	turnDetectorFailed bool
	// The partial transcripts of speech still open: the audio the last one
	// started covered and how long it took, and the audio of the one shown.
	partialRunning        bool
	partialsFailed        bool
	partialEndSample      int
	partialTook           time.Duration
	partialShownEndSample int
	// idleTimer ends the stream when no audio arrives for streamIdleLimit.
	idleTimer *time.Timer
}

// streamingAvailable reports why a streaming utterance cannot be taken, if
// it cannot.
func (d *Dispatcher) streamingAvailable(settings StreamSettings) error {
	if d.detector == nil {
		return errors.New("no speech detector is set: " + SettingSpeechDetectionURL + " (VOICE_INTAKE_SPEECH_DETECTION_URL) is empty")
	}
	_, err := d.transcribers.WithBackup(settings.Transcriber, settings.BackupTranscriber, settings.BackupTranscriberDelay)
	return err
}

// StartStream makes a streaming utterance's stream. The detector and the
// named transcriber must exist.
func (d *Dispatcher) StartStream(utterance Utterance, options StreamOptions) error {
	if d.detector == nil {
		return errors.New("no speech detector is set: " + SettingSpeechDetectionURL + " (VOICE_INTAKE_SPEECH_DETECTION_URL) is empty")
	}
	transcriber, err := d.transcribers.WithBackup(options.TranscriberName, options.BackupTranscriberName, options.BackupTranscriberDelay)
	if err != nil {
		return err
	}
	run, err := d.runFor(utterance)
	if err != nil {
		return err
	}
	run.mutex.Lock()
	defer run.mutex.Unlock()
	if run.stream == nil {
		stream := &audioStream{run: run, utterance: utterance, options: options, transcriber: transcriber, partialTranscriber: withoutBackup(transcriber),
			detector: d.detector, stopRecording: make(chan struct{}), highPass: newHighPassFilter(options.HighPassCutoffHertz)}
		if options.TurnCompleteThreshold > 0 {
			stream.turnDetector = d.turnDetector
			go wakeSpeechService("turn detector", stream.turnDetector)
		}
		go wakeSpeechService(options.TranscriberName, transcriber)
		if !options.Replay {
			// A replay feeds its own audio and always stops itself.
			stream.idleTimer = time.AfterFunc(streamIdleLimit, func() {
				stream.stopFromThisSide(StopReasonAudioStoppedArriving,
					fmt.Sprintf("no audio arrived for %s and the phone posted no stop, so this service ended the recording", streamIdleLimit))
			})
		}
		run.stream = stream
	}
	return nil
}

func (d *Dispatcher) streamOf(utterance Utterance) (*audioStream, error) {
	run, err := d.runFor(utterance)
	if err != nil {
		return nil, err
	}
	run.mutex.Lock()
	stream := run.stream
	run.mutex.Unlock()
	if stream == nil {
		if utterance.AudioStreaming {
			return nil, errors.New("this process has no stream for the utterance; it was started before a restart")
		}
		return nil, ErrNotStreaming
	}
	return stream, nil
}

// AppendStreamAudio adds the bytes at offset to the stream, ignores any part
// already received, scores the new audio and acts on what it hears. It
// answers the total bytes received.
func (d *Dispatcher) AppendStreamAudio(ctx context.Context, utterance Utterance, offset int64, chunk []byte) (int64, error) {
	stream, err := d.streamOf(utterance)
	if err != nil {
		return 0, err
	}
	return stream.append(ctx, offset, chunk)
}

func (stream *audioStream) append(ctx context.Context, offset int64, chunk []byte) (int64, error) {
	stream.mutex.Lock()
	defer stream.mutex.Unlock()
	total := int64(len(stream.pcm))
	if stream.stopped {
		return total, ErrStreamStopped
	}
	if offset > total {
		return total, StreamOffsetAheadError{ExpectedOffsetBytes: total}
	}
	overlap := total - offset
	if overlap >= int64(len(chunk)) {
		return total, nil
	}
	fresh := chunk[overlap:]
	if stream.idleTimer != nil {
		stream.idleTimer.Reset(streamIdleLimit)
	}
	stream.pcm = append(stream.pcm, fresh...)
	heard := fresh
	if stream.highPass != nil {
		heard = stream.highPass.filter(fresh)
		stream.heardPCM = append(stream.heardPCM, heard...)
	} else {
		stream.heardPCM = stream.pcm
	}
	total = int64(len(stream.pcm))
	d := stream.run.dispatcher
	if err := d.store.SetStreamReceivedBytes(stream.utterance.UtteranceID, total); err != nil {
		log.Printf("[stream] ERROR %s: %v", stream.utterance.UtteranceID, err)
	}
	scores, err := stream.detector.Score(ctx, stream.utterance.UtteranceID, heard)
	if err != nil {
		stream.run.recordError(fmt.Sprintf("speech detector: %v", err))
		return total, err
	}
	if stream.endpointer == nil {
		stream.windowSamples = scores.WindowSamples
		stream.endpointer = newEndpointer(scores.WindowSamples)
	}
	stream.probabilities = append(stream.probabilities, scores.Probabilities...)
	for index, probability := range scores.Probabilities {
		stream.act(stream.endpointer.feed(scores.FirstWindow+index, probability), "")
		stream.considerPause()
	}
	stream.considerPartialTranscript()
	stream.checkStopConditions()
	stream.run.speechHeard(stream.endpointer.speechInProgress())
	return total, nil
}

// act passes a detector change on: hearing to the phone, a segment's end,
// with what ended it, to transcription. The caller holds stream.mutex.
func (stream *audioStream) act(event endpointerEvent, turnEnd string) {
	if event.HearingChanged {
		stream.run.hub.publish(eventHearing, map[string]any{"speech": event.Hearing})
	}
	if event.SegmentEnded {
		stream.endSegment(event.StartSample, event.EndSample, turnEnd)
	}
}

// checkStopConditions tells the phone to stop, once, when the recording has
// gone on too long, held no speech, or passed the continuation window after
// the last segment. A segment too weakly heard to transcribe counts as no
// speech for all three. Every measure is audio time, so a replay decides as
// the live stream did.
func (stream *audioStream) checkStopConditions() {
	if stream.stopRecordingSent {
		return
	}
	audioMs := int64(len(stream.pcm) / streamBytesPerMillisecond)
	speaking := stream.endpointer != nil && stream.endpointer.speechInProgress()
	lastSpeechEndMs := int64(stream.lastSpeechEndSample) * 1000 / segmentAudioSampleRate
	switch {
	case audioMs >= stream.options.MaximumRecording.Milliseconds():
		stream.sendStopRecording(StopReasonMaximumDuration)
	case stream.heardSegments == 0 && !speaking && audioMs >= stream.options.NoSpeechTimeout.Milliseconds():
		stream.sendStopRecording(StopReasonNoSpeech)
	case stream.options.Silence > 0 && stream.options.ContinuationWindow > 0 && stream.heardSegments > 0 && !speaking && audioMs-lastSpeechEndMs >= stream.options.ContinuationWindow.Milliseconds():
		stream.sendStopRecording(StopReasonContinuationWindowClosed)
	}
}

// sendStopRecording tells the phone to stop, once. The caller holds
// stream.mutex.
func (stream *audioStream) sendStopRecording(reason string) {
	if stream.stopRecordingSent || stream.stopped {
		return
	}
	stream.stopRecordingSent = true
	close(stream.stopRecording)
	d := stream.run.dispatcher
	if err := d.store.MarkStopRecordingSent(stream.utterance.UtteranceID, reason, d.now().UnixMilli()); err != nil {
		log.Printf("[stream] ERROR %s: %v", stream.utterance.UtteranceID, err)
	}
	stream.run.hub.publish(eventStopRecording, map[string]any{"reason": reason})
	if stream.options.Replay {
		// A replay stops feeding audio by itself.
		return
	}
	time.AfterFunc(stopRecordingGrace, func() {
		stream.stopFromThisSide(StopReasonStopRecordingUnanswered,
			fmt.Sprintf("the phone did not stop recording within %s of stop_recording (%s), so this service stopped taking its audio", stopRecordingGrace, reason))
	})
}

// stopFromThisSide ends a stream the phone left open: its audio is refused
// from here on, and the utterance finishes with what was heard. problem
// says why, for the utterance's errors and the phone.
func (stream *audioStream) stopFromThisSide(stopReason, problem string) {
	if stream.isStopped() {
		return
	}
	d := stream.run.dispatcher
	stream.run.recordError(problem)
	nowMs := d.now().UnixMilli()
	if err := d.StopStream(stream.utterance, nowMs-stream.utterance.ClientClockSkewMs, nowMs, stopReason); err != nil {
		stream.run.recordError(fmt.Sprintf("stop the stream the phone left open: %v", err))
	}
}

// requestStop tells the phone to stop for a reason the dispatcher has: the
// addressee check, say. It does nothing when the phone was already told or
// has stopped.
func (stream *audioStream) requestStop(reason string) {
	stream.mutex.Lock()
	defer stream.mutex.Unlock()
	stream.sendStopRecording(reason)
}

func (stream *audioStream) isStopped() bool {
	stream.mutex.Lock()
	defer stream.mutex.Unlock()
	return stream.stopped
}

// cutSegment is the speech [startSample, endSample) as the transcriber hears
// it, with padding, as a WAV. The caller holds stream.mutex.
func (stream *audioStream) cutSegment(startSample, endSample int) []byte {
	fromByte := max(0, (startSample-segmentPaddingSamples)*2)
	toByte := min(len(stream.heardPCM), (endSample+segmentPaddingSamples)*2)
	return pcmToWAV(stream.heardPCM[fromByte:toByte])
}

// endedSegment is a segment as it was cut: its audio and what was measured.
type endedSegment struct {
	index                      int
	wav                        []byte
	startOffsetMs, endOffsetMs int64
	endpointedAtMs             int64
	strength                   speechStrength
	turnEnd                    string
	// turnCompleteProbability is the turn detector's last word on the pause
	// that ended the segment; nil when it did not answer.
	turnCompleteProbability *float64
	// early is a transcription of this very audio started at the pause.
	early *earlyTranscription
}

// endSegment cuts the speech [startSample, endSample) with padding and has
// it transcribed, unless that was started at the pause. The caller holds
// stream.mutex.
func (stream *audioStream) endSegment(startSample, endSample int, turnEnd string) {
	d := stream.run.dispatcher
	segment := endedSegment{index: stream.nextSegmentIndex, wav: stream.cutSegment(startSample, endSample), endpointedAtMs: d.now().UnixMilli(),
		startOffsetMs: int64(startSample) * 1000 / segmentAudioSampleRate, endOffsetMs: int64(endSample) * 1000 / segmentAudioSampleRate,
		strength: stream.speechStrength(startSample, endSample), turnEnd: turnEnd}
	stream.nextSegmentIndex++
	stream.run.segmentCut(segment.index)
	if pause := stream.pause; pause != nil && pause.speechEndSample == endSample {
		if pause.judged {
			probability := pause.probability
			segment.turnCompleteProbability = &probability
		}
		if pause.transcription != nil && pause.transcription.startSample == startSample {
			segment.early = pause.transcription
		}
	}
	stream.pause = nil
	stream.partialShownEndSample = endSample
	if weakSpeechReason(segment.strength, stream.options.MinimumSegmentMeanSpeechProbability) == "" {
		stream.heardSegments++
		stream.lastSpeechEndSample = endSample
		if stream.options.MaximumSegments > 0 && stream.heardSegments >= stream.options.MaximumSegments {
			// The limit of one quick recording: this segment is sent, and
			// the recording ends. An accidental start beside a conversation
			// would otherwise send a piece at every pause for minutes.
			stream.sendStopRecording(StopReasonSegmentLimit)
		}
	}
	stream.pending.Add(1)
	go func() {
		defer stream.pending.Done()
		stream.transcribeSegment(segment)
	}()
}

// speechStrength is how surely the detector heard speech in a segment.
type speechStrength struct {
	// MeanSpeechProbability is the mean over the segment's windows, from
	// the first it heard as speech to the last.
	MeanSpeechProbability float64
	// VoicedMs is the audio in windows scoring at least the speech-start
	// threshold.
	VoicedMs int64
}

// speechStrength measures the windows of samples [startSample, endSample).
// The caller holds stream.mutex.
func (stream *audioStream) speechStrength(startSample, endSample int) speechStrength {
	if stream.windowSamples <= 0 {
		return speechStrength{}
	}
	first := startSample / stream.windowSamples
	last := min(len(stream.probabilities), (endSample+stream.windowSamples-1)/stream.windowSamples)
	if last <= first {
		return speechStrength{}
	}
	sum, voiced := 0.0, 0
	for _, probability := range stream.probabilities[first:last] {
		sum += probability
		if probability >= speechStartProbability {
			voiced++
		}
	}
	return speechStrength{MeanSpeechProbability: sum / float64(last-first),
		VoicedMs: int64(voiced * stream.windowSamples * 1000 / segmentAudioSampleRate)}
}

// weakSpeechReason says why a segment is too weakly heard to transcribe,
// or is empty when it is not.
func weakSpeechReason(strength speechStrength, minimumMeanSpeechProbability float64) string {
	if minimumMeanSpeechProbability <= 0 || strength.MeanSpeechProbability >= minimumMeanSpeechProbability {
		return ""
	}
	return fmt.Sprintf("weak speech: the detector's mean speech probability over the segment was %.2f, below the %.2f of %s (%d ms voiced), so it was neither transcribed nor sent",
		strength.MeanSpeechProbability, minimumMeanSpeechProbability, SettingMinimumSegmentMeanSpeechProbability, strength.VoicedMs)
}

// transcribeSegment transcribes a cut segment, stores it and hands it to
// dispatch. A failed transcription is stored with no words, so the indexes
// after it are not held up: in a stream nobody sends the segment again.
func (stream *audioStream) transcribeSegment(ended endedSegment) {
	d := stream.run.dispatcher
	utterance, index := stream.utterance, ended.index
	droppedReason := weakSpeechReason(ended.strength, stream.options.MinimumSegmentMeanSpeechProbability)
	var transcript Transcript
	var startedAtMs, transcribedAtMs *int64
	if droppedReason == "" {
		early := ended.early
		if early != nil {
			<-early.finished
		}
		if early == nil || early.err != nil {
			early = &earlyTranscription{startedAtMs: d.now().UnixMilli()}
			ctx, cancel := context.WithTimeout(context.Background(), segmentTranscriptionLimit)
			early.transcript, early.err = stream.transcriber.Transcribe(ctx, ended.wav)
			cancel()
			early.transcribedAtMs = d.now().UnixMilli()
		}
		transcript = early.transcript
		startedAtMs, transcribedAtMs = &early.startedAtMs, &early.transcribedAtMs
		if early.err != nil {
			stream.run.recordError(fmt.Sprintf("segment %d: transcription failed after %d ms, so it is kept with no words: %v", index, early.transcribedAtMs-early.startedAtMs, early.err))
			transcript = Transcript{}
		}
	} else {
		log.Printf("[stream] %s segment %d: %s", utterance.UtteranceID, index, droppedReason)
	}
	transcribedBy := stream.options.TranscriberName
	if transcript.TranscribedBy != "" {
		transcribedBy = transcript.TranscribedBy
	}
	sizeBytes := int64(len(ended.wav))
	durationMs, err := wavDurationMs(ended.wav)
	if err != nil {
		stream.run.recordError(fmt.Sprintf("segment %d: %v", index, err))
	}
	speechEndedAtMs := utterance.SpeechStartedAtMs + ended.endOffsetMs
	segment := Segment{UtteranceID: utterance.UtteranceID, Index: index, Text: spokenText(transcript.Text),
		SpeechEndedAtClientMs: speechEndedAtMs - utterance.ClientClockSkewMs, SpeechEndedAtMs: speechEndedAtMs,
		ClientClockSkewMs: utterance.ClientClockSkewMs, ReceivedAtMs: ended.endpointedAtMs, Source: SegmentSourceStream,
		AudioSizeBytes: &sizeBytes, AudioDurationMs: &durationMs, TranscriptionStartedAtMs: startedAtMs, TranscribedAtMs: transcribedAtMs,
		TranscriptRaw: transcript.Text, DetectedSpeechStartOffsetMs: &ended.startOffsetMs, DetectedSpeechEndOffsetMs: &ended.endOffsetMs,
		EndpointedAtMs: &ended.endpointedAtMs, Transcriber: transcribedBy,
		MeanSpeechProbability: &ended.strength.MeanSpeechProbability, VoicedMs: &ended.strength.VoicedMs, DroppedReason: droppedReason,
		TurnEnd: ended.turnEnd, TurnCompleteProbability: ended.turnCompleteProbability}
	if _, err := d.store.InsertSegment(segment); err != nil {
		stream.run.recordError(fmt.Sprintf("segment %d: store: %v", index, err))
		return
	}
	transcriptEvent := map[string]any{"index": index, "text": segment.Text, "turn_end": segment.TurnEnd, "turn_complete_probability": segment.TurnCompleteProbability}
	if droppedReason != "" {
		transcriptEvent["dropped_reason"] = droppedReason
	}
	stream.run.hub.publish(eventTranscript, transcriptEvent)
	if err := d.SegmentArrived(utterance, segment); err != nil {
		stream.run.recordError(fmt.Sprintf("segment %d: %v", index, err))
	}
}

// StopStream records that the microphone stopped: any open segment ends at
// the end of the audio received, and once every segment is transcribed the
// recording is shared into the kept sessions and the decisions become final.
func (d *Dispatcher) StopStream(utterance Utterance, stoppedAtClientMs, stoppedAtMs int64, reason string) error {
	stream, err := d.streamOf(utterance)
	if err != nil {
		return err
	}
	stream.mutex.Lock()
	if stream.stopped {
		stream.mutex.Unlock()
		return nil
	}
	stream.stopped = true
	if stream.idleTimer != nil {
		stream.idleTimer.Stop()
	}
	if stream.endpointer != nil {
		stream.act(stream.endpointer.finish(len(stream.pcm)/2), TurnEndStop)
	}
	pcm := stream.pcm
	stream.mutex.Unlock()
	stream.run.speechHeard(false)
	if err := d.store.MarkUtteranceStopped(utterance.UtteranceID, stoppedAtClientMs, stoppedAtMs, reason); err != nil {
		return err
	}
	go func() {
		stream.pending.Wait()
		closeContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := stream.detector.Close(closeContext, utterance.UtteranceID); err != nil {
			log.Printf("[stream] ERROR %s: %v", utterance.UtteranceID, err)
		}
		cancel()
		if !stream.options.Replay && len(pcm) > 0 {
			if _, err := d.ReceiveAudio(utterance, utterance.UtteranceID+".wav", "audio/wav", pcmToWAV(pcm)); err != nil {
				log.Printf("[stream] ERROR %s: share the recording: %v", utterance.UtteranceID, err)
			}
		}
		if err := d.Finish(utterance); err != nil {
			log.Printf("[stream] ERROR %s: finish: %v", utterance.UtteranceID, err)
		}
	}()
	return nil
}

// cancelStream stops listening without finishing anything.
func (stream *audioStream) cancel() {
	stream.mutex.Lock()
	already := stream.stopped
	stream.stopped = true
	if stream.idleTimer != nil {
		stream.idleTimer.Stop()
	}
	stream.mutex.Unlock()
	if already {
		return
	}
	stream.run.speechHeard(false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := stream.detector.Close(ctx, stream.utterance.UtteranceID); err != nil {
		log.Printf("[stream] ERROR %s: %v", stream.utterance.UtteranceID, err)
	}
}

// pcmToWAV wraps 16 kHz mono 16-bit PCM in a WAV header.
func pcmToWAV(pcm []byte) []byte {
	var buffer bytes.Buffer
	buffer.Grow(44 + len(pcm))
	write := func(value any) { _ = binary.Write(&buffer, binary.LittleEndian, value) }
	buffer.WriteString("RIFF")
	write(uint32(36 + len(pcm)))
	buffer.WriteString("WAVEfmt ")
	write(uint32(16))
	write(uint16(1))
	write(uint16(segmentAudioChannels))
	write(uint32(segmentAudioSampleRate))
	write(uint32(segmentAudioSampleRate * segmentAudioChannels * segmentAudioBitsPerSample / 8))
	write(uint16(segmentAudioChannels * segmentAudioBitsPerSample / 8))
	write(uint16(segmentAudioBitsPerSample))
	buffer.WriteString("data")
	write(uint32(len(pcm)))
	buffer.Write(pcm)
	return buffer.Bytes()
}

// wavPCM returns the sample bytes of a 16 kHz mono 16-bit WAV.
func wavPCM(wav []byte) ([]byte, error) {
	if _, err := wavDurationMs(wav); err != nil {
		return nil, err
	}
	for offset := 12; offset+8 <= len(wav); {
		chunkID := string(wav[offset : offset+4])
		chunkSize := int(binary.LittleEndian.Uint32(wav[offset+4 : offset+8]))
		start := offset + 8
		if chunkID == "data" {
			end := min(len(wav), start+chunkSize)
			return wav[start : start+(end-start)/2*2], nil
		}
		offset = start + chunkSize + chunkSize%2
	}
	return nil, errors.New("the WAV has no data chunk")
}
