package voiceintake

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/kayushkin/llm-bridge/msg"
)

// preparationMessage is the first message of every waiting session, sent
// before anyone speaks. A model reads a session's whole instructions with the
// session's first message, and here they are some 65,000 tokens: 2 to 4
// seconds of silence when that message is the person's (measured 2026-12-28).
// The words must be the same for every session: the provider keeps what it
// has read by its exact beginning, and Claude Code puts the project's prompt
// files in the first message, so two sessions whose first messages differ
// each pay for the whole reading.
const preparationMessage = "The voice service sent this before anyone spoke, so that you have already read your instructions when someone does. Use no tools and do nothing else. Reply with only the word ready."

// sessionPreparationLimit is how long one preparation may take. A slow one is
// given up, and the next pool check starts another.
const sessionPreparationLimit = 45 * time.Second

// prepareSession sends the preparation message into a session just started
// and waits for its turn to end, so that the next message finds the
// instructions read. It answers what the session said.
func prepareSession(ctx context.Context, bridge SessionBridge, sessionID string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, sessionPreparationLimit)
	defer cancel()
	type ending struct {
		reply string
		err   error
	}
	connected, ended := make(chan struct{}), make(chan ending, 1)
	go func() {
		outcome := ending{err: errors.New("its event stream ended before the preparation did")}
		sawMessage := false
		err := bridge.StreamSessionEvents(ctx, sessionID, func() { close(connected) }, func(event BridgeEvent) bool {
			switch eventType := msg.EventType(event.Type); {
			case eventType == msg.EventUserMessage:
				if _, text := eventMessageIDAndText(event.Data); strings.TrimSpace(text) == preparationMessage {
					sawMessage = true
				}
			case eventType == msg.EventResult && sawMessage:
				reply, _ := resultReply(event.Data)
				outcome = ending{reply: strings.TrimSpace(reply)}
				if outcome.reply == "" {
					outcome.err = errors.New("the preparation got an empty reply")
				}
				return false
			case eventType == msg.EventSessionStatus && turnEndingStatus(event.Data):
				outcome = ending{err: errors.New("the session ended while it was being prepared")}
				return false
			}
			return true
		})
		if err != nil && outcome.err != nil {
			outcome.err = fmt.Errorf("%w: %w", outcome.err, err)
		}
		ended <- outcome
	}()
	select {
	case <-connected:
	case outcome := <-ended:
		return "", outcome.err
	}
	if err := bridge.SendMessage(ctx, sessionID, preparationMessage); err != nil {
		return "", fmt.Errorf("send the preparation message: %w", err)
	}
	outcome := <-ended
	return outcome.reply, outcome.err
}
