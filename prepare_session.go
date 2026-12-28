package voiceintake

import (
	"context"
	"errors"
	"fmt"
	"log"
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

// prepare gives a session just started its first turn, the preparation
// message, so that the next message finds the instructions read, and then the
// person's briefing when there is one. A briefing that fails is logged and the
// session is used without it.
func (pool *SessionPool) prepare(ctx context.Context, principalID, sessionID string) error {
	// The program runs while the session reads its instructions.
	type briefing struct {
		text string
		err  error
	}
	briefed := make(chan briefing, 1)
	go func() {
		text, err := pool.briefings.For(ctx, principalID)
		briefed <- briefing{text, err}
	}()
	if _, err := sendAndAwaitReply(ctx, pool.bridge, sessionID, preparationMessage); err != nil {
		return err
	}
	facts := <-briefed
	if facts.err == nil && facts.text != "" {
		_, facts.err = sendAndAwaitReply(ctx, pool.bridge, sessionID, briefingIntroduction+"\n\n"+facts.text)
	}
	if facts.err != nil {
		log.Printf("[pool] ERROR session %s has no briefing: %v", sessionID, facts.err)
	}
	return nil
}

// sendAndAwaitReply sends a message of the service's own into a session and
// waits for its turn to end. It answers what the session said.
func sendAndAwaitReply(ctx context.Context, bridge SessionBridge, sessionID, message string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, sessionPreparationLimit)
	defer cancel()
	type ending struct {
		reply string
		err   error
	}
	connected, ended := make(chan struct{}), make(chan ending, 1)
	go func() {
		outcome := ending{err: errors.New("the session's event stream ended before the reply")}
		sawMessage := false
		err := bridge.StreamSessionEvents(ctx, sessionID, func() { close(connected) }, func(event BridgeEvent) bool {
			switch eventType := msg.EventType(event.Type); {
			case eventType == msg.EventUserMessage:
				if _, text := eventMessageIDAndText(event.Data); strings.TrimSpace(text) == message {
					sawMessage = true
				}
			case eventType == msg.EventResult && sawMessage:
				reply, _ := resultReply(event.Data)
				outcome = ending{reply: strings.TrimSpace(reply)}
				if outcome.reply == "" {
					outcome.err = errors.New("the reply was empty")
				}
				return false
			case eventType == msg.EventSessionStatus && turnEndingStatus(event.Data):
				outcome = ending{err: errors.New("the session ended before the reply")}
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
	if err := bridge.SendMessage(ctx, sessionID, message); err != nil {
		return "", fmt.Errorf("send: %w", err)
	}
	outcome := <-ended
	return outcome.reply, outcome.err
}
