package voiceintake

import (
	"context"
	"sync"
)

// UtteranceEvent is one Server-Sent Event of GET /api/voice/utterances/{id}/events.
type UtteranceEvent struct {
	Name string
	Data any
}

// Event names, as the contract spells them. eventError is the one addition:
// a failure the phone would otherwise only see as silence.
const (
	eventDispatch     = "dispatch"
	eventDecision     = "decision"
	eventSessionEvent = "session_event"
	eventDone         = "done"
	eventError        = "error"
	// Contract v2, for streaming utterances.
	eventHearing       = "hearing"
	eventTranscript    = "transcript"
	eventStopRecording = "stop_recording"
	// Held words: the person confirms them, or they are never sent.
	eventAwaitingConfirmation = "awaiting_confirmation"
	eventConfirmationEnded    = "confirmation_ended"
	// One press, one session: a later segment sent into the session, and
	// words the addressee check withheld, which wait for the person to send
	// them anyway.
	eventFollowUp        = "follow_up"
	eventNotForAssistant = "not_for_assistant"
	// Contract v3: the words heard so far of speech still going on.
	eventPartialTranscript = "partial_transcript"
)

// eventHub keeps every event of one utterance, so a subscriber that connects
// late reads the whole history before the live events, and none is dropped.
// A partial event is the exception: only the latest is kept, a transcript
// discards it, and a subscriber may never see one.
type eventHub struct {
	mutex   sync.Mutex
	history []UtteranceEvent
	// partial is the latest partial event, nil when none is current;
	// partialNumber counts them, so a subscriber gets each once.
	partial       *UtteranceEvent
	partialNumber int
	changed       chan struct{}
	closed        bool
}

func newEventHub() *eventHub {
	return &eventHub{changed: make(chan struct{})}
}

// publish appends an event; after close it does nothing.
func (hub *eventHub) publish(name string, data any) {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	if hub.closed {
		return
	}
	hub.history = append(hub.history, UtteranceEvent{Name: name, Data: data})
	if name == eventTranscript || name == eventDone {
		hub.partial = nil
	}
	hub.wakeFollowers()
	if name == eventDone {
		hub.closed = true
	}
}

// publishPartial replaces the current partial event.
func (hub *eventHub) publishPartial(name string, data any) {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	if hub.closed {
		return
	}
	hub.partial = &UtteranceEvent{Name: name, Data: data}
	hub.partialNumber++
	hub.wakeFollowers()
}

// wakeFollowers tells every follower something changed. The caller holds
// hub.mutex.
func (hub *eventHub) wakeFollowers() {
	close(hub.changed)
	hub.changed = make(chan struct{})
}

func (hub *eventHub) isClosed() bool {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	return hub.closed
}

// follow calls deliver for every event from the first, waiting for new ones,
// until done is delivered or ctx ends.
func (hub *eventHub) follow(ctx context.Context, deliver func(UtteranceEvent) error) error {
	next, partialsSeen := 0, 0
	for {
		hub.mutex.Lock()
		pending := append([]UtteranceEvent(nil), hub.history[next:]...)
		if hub.partial != nil && hub.partialNumber > partialsSeen {
			pending = append(pending, *hub.partial)
		}
		partialsSeen = hub.partialNumber
		changed := hub.changed
		hub.mutex.Unlock()
		for _, event := range pending {
			if err := deliver(event); err != nil {
				return err
			}
			if event.Name != eventPartialTranscript {
				next++
			}
			if event.Name == eventDone {
				return nil
			}
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
