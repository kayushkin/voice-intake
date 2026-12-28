package voiceintake

import (
	"context"
	"fmt"
	"log"
	"time"
)

// wakeLimit bounds one wake-up call. It is long: a service whose memory has
// been given to something else needs seconds to get it back.
const wakeLimit = 20 * time.Second

// wakeable is a speech service that answers its first call after an idle
// spell slowly. Woken when a recording starts, it is ready by the time the
// person has finished speaking: on 2026-12-28 the first transcription after a
// quiet hour took 3.4 s and the ones after it 0.1 s.
type wakeable interface {
	// WakeUp makes the service do its work once on silence.
	WakeUp(ctx context.Context) error
}

// silence is one second of it, as 16 kHz mono 16-bit PCM.
func silence() []byte { return make([]byte, segmentAudioSampleRate*2) }

// WakeUp transcribes a second of silence.
func (t *WhisperServerTranscriber) WakeUp(ctx context.Context) error {
	_, _, err := t.transcribe(ctx, pcmToWAV(silence()))
	return err
}

// WakeUp judges a second of silence.
func (d *SpeechServerTurnDetector) WakeUp(ctx context.Context) error {
	_, err := d.CompleteProbability(ctx, silence())
	return err
}

// WakeUp wakes both services, the backup too: it is asked just when the first
// one is slow.
func (t *transcriberWithBackup) WakeUp(ctx context.Context) error {
	go wakeSpeechService(t.backupName, t.backup)
	if first, ok := t.first.(wakeable); ok {
		return first.WakeUp(ctx)
	}
	return nil
}

// wakeSpeechService wakes one service, when it can be woken. A failure is
// logged and changes nothing: the call that needs the service meets it again
// and says so to the person.
func wakeSpeechService(name string, service any) {
	sleeper, ok := service.(wakeable)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), wakeLimit)
	defer cancel()
	started := time.Now()
	if err := sleeper.WakeUp(ctx); err != nil {
		log.Printf("[wake] ERROR %s: %v", name, fmt.Errorf("after %s: %w", time.Since(started).Round(time.Millisecond), err))
		return
	}
	if took := time.Since(started); took > time.Second {
		log.Printf("[wake] %s took %s to wake", name, took.Round(time.Millisecond))
	}
}
