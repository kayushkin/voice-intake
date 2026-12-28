# voice-intake

A Go service that takes speech transcripts from a phone and puts them into
agent sessions on [llm-bridge-server](https://github.com/kayushkin/llm-bridge-server),
as fast as it can, and streams the sessions' replies back.

A person presses a button on the phone and speaks. The phone cuts the speech
into segments at each pause and posts each segment as soon as it has it. The
service sends segment 0 to a session that is already running, and for each
later segment decides — with a fast model's help — whether it continues the
earlier request or is a request of its own. It stops the sessions it does not
keep. Every session is created as the person, so each request is a real
conversation in that person's chat.

Go, SQLite, `llm-bridge/servicesettings` for configuration. MIT license.

## Routes

The phone reaches the service through a front door that checks the person's
sign-in and adds `X-Principal-Id`. The service takes requests only from
loopback, and every `/api/voice/` route needs `X-Principal-Id` (401 without
it) naming an enabled principal in principal-store (403 for an unknown or
disabled one, 502 when principal-store does not answer). An utterance
belonging to another principal is a 404.

Every phone request carries `X-Client-Now-Ms` (the phone's clock in epoch
milliseconds). The service takes server time minus that as the clock skew of
the request and turns each phone timestamp in the same request into server
time with it. Both values are stored.

| Route | Does |
|-------|------|
| `POST /api/voice/utterances` | `{"client_utterance_id","mode","strategy","trigger","speech_started_at_ms"}` and optionally `"target"` (below) and `"trigger_detail"` (what started the trigger, at most 500 characters) → 201 `{"utterance_id":"utterance_000001"}`; the same `client_utterance_id` again → 200, same row; a target session or signal that is missing or someone else's → 404, a signal that is a notification → 409 (one already closed is not found, 404), the bridge not answering → 502 |
| `POST /api/voice/utterances/{id}/segments` | `{"index","text","speech_ended_at_ms"}` → 202 and dispatch; an index already received → 200, ignored; after cancel → 409 |
| `POST /api/voice/utterances/{id}/segments/{index}/audio?speech_ended_at_ms=…` | body the segment's sound, `audio/wav`, 16 kHz mono 16-bit PCM; transcribed, then handled as a text segment with that index → 202 `{"text","transcription_ms","audio_duration_ms","status":"accepted"}`; no words → 200 `"status":"no words"`, stored, not dispatched; an index already received → 200, not transcribed; after cancel → 409; transcription failed → 502, nothing stored; no transcription service set → 503 (an addition: see *Contract changes*) |
| `POST /api/voice/utterances/{id}/finish` | `{"ended_at_ms"}` → 200; decisions become final once every received segment is handled |
| `POST /api/voice/utterances/{id}/cancel` | → 200; stops the session the utterance started, and discards words held for confirmation or withheld by the addressee check |
| `POST /api/voice/utterances/{id}/confirm` | optional `{"text"}`, which must be the words held → 200 `{"utterance_id","status":"confirmed"}` and the words are sent; nothing held, or already confirmed, canceled or expired → 409; other words → 409 (an addition: see *Confirmation*). It also sends words the addressee check withheld (*The addressee check*) |
| `POST /api/voice/utterances/{id}/audio?filename=…` | body the bytes, `audio/wav`, `audio/ogg` or `audio/flac` → 200 `{"shared_into":[…]}`; kept in the data directory and shared into every session the utterance still keeps, and into any it starts later |
| `GET /api/voice/utterances/{id}` | the row: segments, the session with its role, timings and `follow_ups`, decisions, `addressee_checks`, and the continuation judgments of utterances made before one press became one session |
| `GET /api/voice/utterances?limit=50` | the caller's utterances, newest first; with `detail=record` each row is the whole record as `GET /api/voice/utterances/{id}` answers it (segments, sessions, decisions, addressee checks); any other `detail` → 400 |
| `GET /api/voice/utterances/{id}/events` | Server-Sent Events, below |
| `GET /api/voice/settings`, `PATCH /api/voice/settings` | the settings below; an unknown field or a value of the wrong type is 400 and nothing is written |
| `POST /api/voice/utterances/{id}/audio-stream?offset_bytes=N` | contract v2: body raw 16 kHz mono 16-bit PCM → 200 `{"received_bytes"}`; an offset below the total is a repeat, its overlap ignored; above it → 409 `{"expected_offset_bytes"}`; after stop → 409 |
| `POST /api/voice/utterances/{id}/stop` | contract v2: `{"ended_at_ms","reason"}` → 200; reason is `user`, `reply_playing`, `max_duration`, or a `stop_recording` reason sent back: `continuation_window_closed`, `no_speech`, `segment_limit` or `not_for_assistant` |
| `GET /api/voice/latency?group_by=strategy\|pooled\|trigger\|source\|configuration` | median intervals per group, below |
| `POST /api/voice/replay-recordings?expected_text=…&ground_truth_transcriber=…` | body a 16 kHz mono WAV → 201 the recording, with the true speech end from the transcriber's word times (or `true_speech_end_ms` with `true_speech_end_source`) |
| `GET /api/voice/replay-recordings` | every recording kept for replay |
| `POST /api/voice/replay-configurations`, `GET …` | a named way to run a replay, below |
| `POST /api/voice/replays` | `{"configuration_id", "recording_id"}` or `{"configuration_id","text"}` → 202 the replay; it runs in the background |
| `GET /api/voice/replays?configuration_id=…`, `GET /api/voice/replays/{replay_id}` | replays with their utterance, transcript, word accuracy, replies and timings |
| `GET /api/voice/app/releases/latest` | the phone app's newest published build: `{"version_code","version_name","commit","sha256","size_bytes","published_at_ms"}`; none published → 404 (an addition: see *Contract changes*) |
| `GET /api/voice/app/releases/{version_code}/apk` | that build's APK, `application/vnd.android.package-archive`, with `Range` support; unknown version → 404 |
| `POST /admin/app/releases?version_code=…&version_name=…&commit=…` | loopback only, header `X-Voice-Intake-Publish-Token`; body the signed APK, `application/vnd.android.package-archive` → 201 the release row. A version code at or below any published one → 409; a body that is not a zip → 400; no token set → 503. Not under `/api/voice/`, so dash does not carry it |
| `GET /admin/app/releases` | the same gate: every release, newest first |
| `GET /health` | `{"status":"ok"}` |
| `GET /settings` | every setting, where its value came from; secrets only as set or not |

### Events

`GET …/events` sends the utterance's whole history first and then live events,
until the utterance is final and its session has finished its turn, or fifty
minutes pass. `done` is never sent while a streamed recording still runs. A comment line every 15 seconds keeps proxies from closing a
quiet stream; the answer carries `X-Accel-Buffering: no`.

- `event: dispatch` `{"session_id","segment_indexes","text","role":"speculative"}`
- `event: decision` `{"session_id","role":"kept|superseded","reason"}`. An utterance's one session is `kept` as soon as it is dispatched; `superseded` now only ends a session whose words were withheld and never sent. (`separate` was a role until one press became one session.)
- `event: follow_up` `{"session_id","segment_indexes","text","interrupted_reply"}` when a later segment is sent into the session as its next message; `interrupted_reply` is true when the earlier turn was still running and was interrupted (an addition: see *Contract changes*)
- `event: session_event` `{"session_id","event":<the llm-bridge-server event, unchanged>}`, for a session not superseded. The reply is the `result` event's text, and a session sent a follow-up has one `result` per turn. While the person is speaking these events are kept back (*How segments are dispatched*).
- `event: not_for_assistant` `{"text","reason","model","expires_at_ms"}` when the addressee check withheld the words (*The addressee check*)
- `event: error` `{"message"}`, when a session could not be started, sent to or stopped (an addition: see *Contract changes*)
- `event: done` `{}`
- `event: awaiting_confirmation` `{"text","expires_at_ms"}` when the words are held for the person to confirm, and `event: confirmation_ended` `{"state":"confirmed|cancelled|expired"}` when that ends (additions: see *Confirmation*)
- Streaming utterances also get `event: hearing` `{"speech"}` when the detector starts or stops hearing speech, `event: partial_transcript` `{"index","text"}` with the words so far, `event: transcript` `{"index","text","turn_end","turn_complete_probability"}` once a segment is transcribed, and `event: stop_recording` `{"reason":"continuation_window_closed|max_duration|no_speech|segment_limit|not_for_assistant"}`, sent once.

## Streaming: the server ends the segments

An utterance made with `"audio_streaming":true,"audio_format":"pcm_s16le_16000_mono"` sends its sound as it is recorded, and this service cuts it into segments. Byte 0 of the stream is `speech_started_at_ms`. Each chunk is scored by speech-server's Silero voice activity detector (`VOICE_INTAKE_SPEECH_DETECTION_URL`), 32 ms windows with the LSTM state kept across chunks; the endpointer in `speech_detection.go` hears speech from a window scoring 0.5, keeps hearing it down to 0.35, and ends a segment when silence has lasted `endpoint_silence_ms` (`eager_silence_ms` under the eager strategy). Speech shorter than 200 ms — a click, the phone's start tick — is dropped. Before the detector hears a chunk it passes a second-order high-pass filter at `high_pass_cutoff_hz` (0: none), which cuts the rumble of wind and of the phone being handled; the segment is cut from the filtered audio, and the recording shared into sessions is the audio as sent. A posted segment's audio passes the same filter before it is transcribed. A segment whose mean speech probability, over its windows from the first heard as speech to the last, is below `minimum_segment_mean_speech_probability` (0: none) is noise the detector half-heard: it is stored with no words, `mean_speech_probability`, `voiced_ms` and a `dropped_reason`, is not transcribed, and holds its index like any segment with no words; its `transcript` event carries `dropped_reason`. Every streamed segment records its `mean_speech_probability` and `voiced_ms`. A segment is cut with 200 ms either side, transcribed by the `transcriber` setting's service, stored with source `stream`, and dispatched like any other. Long mode and the manual strategy end no segment on a pause: the speech is one segment, cut at `stop`. `stop_recording` is sent when `maximum_recording_ms` of audio has arrived, when `no_speech_timeout_ms` has passed with no speech, (quick mode) when `continuation_window_ms` has passed since the last segment's speech ended, (quick mode) when the recording has cut `maximum_quick_segments` segments (`segment_limit`), or when the addressee check judged the words were not meant for the assistant (`not_for_assistant`). A segment too weakly heard to transcribe counts as no speech for all of these: noise at every pause neither keeps the window open, nor stops `no_speech`, nor counts toward the limit. **A streamed recording ends only by its stop**: the continuation window is the stream's own, in audio time, and nothing becomes final, and `done` is not sent, while the microphone is open. (Until 2026-11-25 the dispatcher ran a window of its own in real time; on `utterance_000375` it sent `done` first, the `stop_recording` that followed was dropped, and the phone recorded for three minutes.) A phone that does not post `stop` within 10 seconds of `stop_recording`, or that sends no audio for 20 seconds, has its stream ended from this side, with `stop_reason` `stop_recording_unanswered` or `audio_stopped_arriving` and an `error` event; audio after that is 409. At `stop` an open segment ends at the end of the audio received; once every segment is transcribed the recording is shared into the session as `utterance_NNNNNN.wav` and the utterance becomes final. A failed transcription in a stream stores the segment with no words, so later segments are not held up.

### When a segment ends: the turn detector

Silence alone is a poor sign that someone has finished: 500 ms cuts a person
off who is thinking, and makes everyone else wait. With
`VOICE_INTAKE_TURN_DETECTION_URL` set, a pause under the endpoint strategies
goes like this (`turn_detection.go`):

- After `turn_check_silence_ms` (200) of silence two things start at once: the turn detector, a small model that listens to the last 8 seconds for whether the voice sounds finished, and the transcription of the speech so far.
- A probability of `turn_complete_threshold` or more ends the segment there and then, if the person is still silent, and the words are already on their way: `turn_end` `detector`.
- Below 0.1 the person is in the middle of a thought, and only `maximum_turn_silence_ms` (1200) ends the segment: `turn_end` `silence`. The detector is asked again after each further 200 ms.
- Between the two it is unsure. Then, until it has answered once, and whenever it fails, the plain rule holds: `endpoint_silence_ms` of silence ends the segment. A failure is logged once per recording and is no error for the phone.
- If the person speaks on, the words transcribed at the pause go out as a `partial_transcript`, and the segment goes on.

When a recording starts, the transcriber, the backup and the turn detector each
get one second of silence to work on. A service that has been idle answers its
first call slowly, and this way that call is over before the person has
finished speaking. A wake-up that fails, or takes over a second, is a log line.

While a person speaks, `partial_transcript_interval_ms` of audio at a time,
everything said so far in the segment (its last 30 seconds) is transcribed
again and sent as `partial_transcript`. One runs at a time, and each waits at
least four times as long as the last one took.

## Replays

A replay runs a stored recording through the streaming path at the pace it was spoken, in 200 ms chunks, or sends a stored text, under a named **configuration**: detector and `endpoint_silence_ms`, `transcriber`, `dispatch` (`session`, `oneshot` — one `POST /instances/{id}/oneshot` call with no tools — or `none`), `instance_id`, `model`, `effort`, `working_directory` and the `prompt_variant` it stands for, `service_tier`, the turn detector's `turn_complete_threshold` (0: not asked), `turn_check_silence_ms` and `maximum_turn_silence_ms`, `warm_session` (start the session first and give it 15 s, as the pool did before it prepared sessions), `prepared_session` (with `warm_session`: send it the preparation message and wait for the reply, as the pool does) and `max_budget_usd` (required for sessions). The replay stops as the phone would: on `stop_recording`, or with reason `user` where the recording ends. Its sessions are stopped and archived once their turn is over. A recording's true speech end, from word times, is what `endpoint_delay` is measured against. `GET /api/voice/latency?group_by=configuration` reports per configuration the medians of `endpoint_delay`, `detected_speech_end_error`, `transcription`, `speech_end_to_transcribed`, `dispatched_to_first_block`, `dispatched_to_result`, `speech_end_to_first_block` and `speech_end_to_result` (speech end is the true end for a recording and the send for a text), the mean word accuracy against the expected text (spoken numbers read as digits), and the sum of the turns' reported cost.

## How segments are dispatched

**One press, one session.** A segment posted as audio is transcribed first
(below) and from then on is the same as one posted as text. A segment whose
transcript has no words holds its index, so later segments do not wait for
it, and is otherwise skipped.

- **The first segment with words** goes at once to a waiting pooled session when one is ready and its text runs at the default effort; otherwise to a new session. `dispatch` is sent with role `speculative` and, at once, `decision` with role `kept`. No other session is started for the utterance.
- **Every later segment with words** is sent into that session as its next message, and `follow_up` says so. The session holds every earlier word and its own reply, so it is the one to judge whether the new words continue the request, change it or ask something new; nothing here decides that. When the earlier turn is still running it is interrupted first (llm-bridge-server `POST /sessions/{id}/interrupt`), `interrupted_reply` is true, and none of that turn's later events are passed on. The bridge ends an interrupted turn with an empty `result` of its own some 50 to 80 ms later, so the new message is sent only after that result has come (or 2 seconds have passed), events are dropped until the new message's own echo shows on the session's stream, and a block or result that carries a message id of the interrupted turn is dropped however late it comes. The bridge's `turn_id` is no help here: it stamps the old turn's last events with the new turn's id.
- **Replies wait while the person speaks.** For a streamed recording, session events are kept back from the moment the detector hears speech until that speech's segment has been handled. If it had words, a turn still running is interrupted and its kept-back draft is dropped, so the phone never speaks an answer to half a request; a turn that had finished has its kept-back reply passed on first, since the session answers the new words as one who has said it. If the speech had no words, the kept-back events go out.
- **The limit.** A quick recording sends at most `maximum_quick_segments` segments (5). A streamed one is told to stop when the last of them ends; segments the phone cuts itself are not sent past it, and an `error` event says so once. Zero is no limit.
- **Final.** The utterance becomes final after `finish` (for a streamed one, after `stop`, once every segment is transcribed), or, for segments the phone cuts itself, when `continuation_window_ms` passes with no new segment. `done` follows once the session has finished its turn.
- **Segments are handled one at a time per utterance, in index order.** A segment that arrives out of order waits for the missing index.
- **Effort** is `default_effort` unless the first segment's text contains one of `effort_raising_phrases` (any case) or the utterance is in long mode, and then `raised_effort`, on `raised_instance_id` and `raised_model` when they are set. A raised text never goes to a pooled session, which runs at the default.
- **The record.** The session's row holds its first message and that turn's timings and reply; each later message is one of its `follow_ups`, with `segment_indexes`, `text`, `interrupted_reply`, `sent_at_ms`, `first_block_at_ms`, `result_at_ms`, `reply_text`, `turn_cost_usd` and `error`. The latency table measures first turns.

Until 2026-11-25 a later segment started two more sessions (the request
joined with it, and it alone) and a judge model chose which to keep. On
`utterance_000381` an accidental start beside a conversation made 19 voice
sessions and about 47 helper calls from one press, and the judge failed
every time. The `continuation_judgments` of utterances from before are kept.

## The addressee check

An accidental start records whoever is talking. So beside the session,
never ahead of it, a model reads the words heard so far and says whether
they were meant for the assistant (`addressee_check.go`, llm-bridge-server
`POST /oneshot` on `addressee_check_model_role`). One check runs at a time;
words that arrive while it runs make it run again on all of them. Typed
words (`trigger` `keyboard`), replays, and utterances whose words are held
for confirmation or go to the person's own session or question are not
checked. Each check is a row of the utterance's `addressee_checks`: `text`,
`for_assistant` (null when it failed), `reason`, `model`, `model_role`,
`started_at_ms`, `duration_ms`, `error`.

- **For the assistant:** nothing changes.
- **Not for the assistant:** at once, without waiting for segments still being sent, the session's turn is interrupted, its events are no longer passed on and no later segment is sent to it; a streamed recording gets `stop_recording` with reason `not_for_assistant`; and once every word is in, the words are held and `event: not_for_assistant` `{"text","reason","model","expires_at_ms"}` is sent, `text` being every word heard and `reason` the model's few words. They then wait as held words do (*Confirmation*), with `confirmation_reason` `not_for_assistant` on the utterance: `POST …/confirm` sends them again, whole, into the same session; `POST …/cancel` discards them and stops and archives the session; after two minutes they expire, and the session is stopped, archived and marked `superseded`. **A client must never send these by a countdown**: that is why they are not sent as `awaiting_confirmation`.
- **The check fails:** an `error` event says it did not run and that the words were sent unchecked. Nothing is held.

The check takes a few seconds on this kind of model call, about as long as
the session takes to say its first words, which is why it runs beside the
session: ahead of it, every answer would wait for it. The cost is that an
accidental start still gives one session a few seconds to act before it is
interrupted.

## Targets: where the words go

`target` on `POST /api/voice/utterances` says where the words go. Leaving it
out is the same as `{"kind":"pool"}`.

- `{"kind":"pool"}`: as above. A pooled voice session, or a fresh one like it, with later segments sent into it.
- `{"kind":"new_session"}`: an ordinary chat session, started as the chat's New button starts one: on the instance the chat would pick from llm-bridge-server's `bridge-prefs` (the recorded last instance if it is enabled, else an enabled instance of the recorded last harness, preferring one with a last session), with type `interactive`, purpose `chat` and origin `voice-intake`, and with no model, effort, spend ceiling or tools sent, so the bridge pins the chat's harness defaults. Not a pooled session, and not the voice working directory or its short prompt. Segments are dispatched as for the pool, the one session being a chat session; the effort-raising phrases and the raised settings do not apply.
- `{"kind":"session","session_id":"br_…"}`: the words go as the next message of a session the person already has. The bridge is asked, as the person, at create (404 if the session is missing or not theirs) and again by the send itself.
- `{"kind":"signal","signal_id":"sig_…"}`: the words answer an open question through llm-bridge-server's `POST /signals/{id}/answer`. The bridge resolves the questions of one call or turn only all at once, so every open question that shares the signal's session and request id gets the same words. A notification is 409 at create, and a question already answered or dismissed is 404, since only open signals are read.

For `session` and `signal` nothing is sent segment by segment: the segments are kept, in order, and sent joined as **one message when the utterance finishes** (once confirmed, when the client asked for that: *Confirmation*) (after `finish`, or once a streamed utterance's `stop` has every segment transcribed). Streaming still ends segments at pauses, so `stop_recording` still comes when the continuation window closes. The reply streams on `/events` as `session_event`, with one `dispatch` and one `decision` (`kept`) for the person's session. When the bridge is first asked for an existing session's events it sends that session's last turn again; those events, and the user message itself, are not passed on, so the first `result` the phone sees is the reply to these words (when the answer goes to a tool call still parked in a running turn, that turn's events are passed on at once). The person's session is never stopped or archived from here, not even by `cancel`, and the recording is not shared into it. A message sent while the session is still mid-turn may be followed first by that turn's own result.

## Confirmation: nothing goes to a session or a question unchecked

For targets `session`, `signal` and `new_session` a client that can show the
words and send a confirm asks for them to be **held** with
`"confirm_before_send": true` on create. Left out, the hold is off, so a client
with no confirm screen is never left with words that expire unsent. Held: at finish (for a streamed utterance, once `stop` has every segment
transcribed) the segments are joined, stored as `confirmation_text`, and sent
to the phone as `event: awaiting_confirmation` `{"text","expires_at_ms"}`.
Nothing is sent until `POST …/confirm`; then they go as described above, and
`new_session` starts one chat session for the joined words. `POST …/cancel` discards them. Held words nobody confirms expire
after two minutes, recorded as `expired` and never sent. Each ending sends
`event: confirmation_ended` `{"state"}`, and the decisions become final then,
so `done` comes after it. Without the hold the words go at
finish; `true` on the pool is 400, since quick questions are sent at
once. Confirm, cancel and expiry race safely: the first to change
`confirmation_state` from `awaiting` wins, and a later confirm is 409. Held
words survive a restart of this service, with their own expiry.

## The pool

**A waiting session is prepared** (`prepare_waiting_sessions`). A model reads
a session's whole prompt with the session's first message, and with 65,000
tokens of it that cost the person 2 to 4 seconds of silence. So the service
sends each waiting session one fixed message, and the session counts as ready
when its reply has come. Words that arrive meanwhile wait for that session,
which is further along than a new one would be. The message is the same for
every session, because the provider recognizes what it has read by its exact
beginning: after the first, a preparation reads the prompt from the
provider's cache. It shows in the chat as the conversation's first exchange;
its reply never goes to the phone.

**A briefing answers the everyday questions without a lookup**
(`briefing_commands`). "What's on today" took 5 to 18 seconds, almost all of it
the agent calling a calendar. For a person named in this setting, the service
runs their program after the preparation and sends what it prints (the time,
their calendar, what is switched on at home) as a second message, which the
session has also read before it counts as ready. The program is host setup and
prints that one person's facts; it gets their id in
`VOICE_INTAKE_BRIEFING_PRINCIPAL_ID` and none of this service's tokens, must
end within 15 seconds and print at most 32 KB. When it fails, the session is
used without a briefing and the log says why. A briefing is as old as its
session, usually under 15 minutes, because the bridge stops an idle session
then and a new one takes its place.

`pool_size` sessions per person are started ahead of speech, with the default
effort, model, instance and working directory, and titled "Voice: ready for
speech" until text arrives and the session is renamed to it. A person's pool
starts filling at their first utterance, and at start for everyone who has
made one. A waiting session the bridge reports `aborted`, `error`,
`disconnected` or `completed` is given up. One the bridge's idle reaper
stopped reads `completed`; resuming it would take longer than a session
that is already waiting. The reaper stops a
session nobody has spoken to for 15 minutes, so after any quiet spell the
waiting session is dead: **when a recording starts** the pool asks the
bridge for each waiting session's state, gives up the dead ones and starts
their replacements, so a new session is warming while the person is still
speaking. The same check runs every `VOICE_INTAKE_POOL_CHECK_INTERVAL_SECONDS`
(60), so that the replacement has usually finished starting before anyone
speaks. (Until 2026-11-25 the dead one was found only when the first
segment came for it, and that segment's session started from nothing.) Each session row
records whether it was pooled and the state the pooled session was in, so
pooled and fresh sessions can be compared. Changing a setting the pool
depends on gives up the waiting sessions that no longer match.

## Ultra

A question sent with `depth` `ultra`, or whose words begin or end with "ultra"
or say "ultra mode", starts a session with `ultra_instance_id`, `ultra_model`
and `ultra_effort` instead of the defaults. It never comes from the pool. The
answer may take minutes: the utterance follows its turn for up to 45 minutes
instead of five.

## Transcription

`POST …/segments/{index}/audio` and a streamed segment send the WAV to the
transcription service the `transcriber` setting names in
`VOICE_INTAKE_TRANSCRIBERS`: a whisper.cpp `whisper-server`, or speech-server
(`speech-server/`), which keeps a Parakeet TDT model in memory, answers the
same inference form and adds word times. Measured on four phone recordings
cut to their speech: Parakeet 0.6b q8_0 0.2–0.45 s, whisper base.en about
1.0 s, the same words. Whisper is called at temperature 0 and whisper's full 30-second audio context: a context sized
to the clip was about three times faster when measured, but repeated
sentences and turned silence into words. The transcript is kept as the
server gave it (`transcript_raw`); the segment's text is that with
whitespace joined into single spaces, and empty when it is only a marker
such as `[BLANK_AUDIO]`. A failed transcription is written to the
utterance's errors and sent as `event: error`, and stores no segment, so the
phone may send the same index again.

With `backup_transcriber` set, live speech that `transcriber` has failed to
transcribe, or has not transcribed within `backup_transcriber_delay_ms`, is
sent to the backup as well, and the first answer is used. The segment's
`transcriber` names the one that answered, and each time the backup is asked is
a log line. Partial transcripts and posted segment audio never use the backup.

## Timings and latency

All times are milliseconds since the epoch, server clock. Per utterance:
speech start, received, finished, finalized, canceled. Per segment: speech
end, received, and for audio segments transcription started and ended
(`transcription_ms` is the difference). Per session: dispatch started, dispatched (the send returned),
first words of the reply (`first_text_at_ms`: the first text delta of a
`stream` event, or the first text block), first `block` event, `result` event, stopped. `GET /api/voice/latency?group_by=strategy|pooled|trigger|source` groups
every dispatched session's first turn and reports, per group, the median of
`speech_end_to_received`, `transcription`, `speech_end_to_transcribed`, `received_to_dispatched`, `speech_end_to_dispatched`,
`dispatched_to_first_block`, `dispatched_to_first_text`, `dispatched_to_result`, `speech_end_to_first_block`,
`speech_end_to_first_text` and `speech_end_to_result`, each measured from the speech end of the last
segment the session's text holds, with the number of samples behind each.

## Settings

| Key | Default | Variable |
|-----|---------|----------|
| `pool_size` | 1 | `VOICE_INTAKE_POOL_SIZE` |
| `continuation_window_ms` | 8000 | `VOICE_INTAKE_CONTINUATION_WINDOW_MS` |
| `default_effort` | low | `VOICE_INTAKE_DEFAULT_EFFORT` |
| `default_model` | empty: the harness default | `VOICE_INTAKE_DEFAULT_MODEL` |
| `effort_raising_phrases` | think hard, think carefully, take your time | `VOICE_INTAKE_EFFORT_RAISING_PHRASES` |
| `addressee_check_model_role` | efficient | `VOICE_INTAKE_ADDRESSEE_CHECK_MODEL_ROLE` |
| `maximum_quick_segments` | 5 | `VOICE_INTAKE_MAXIMUM_QUICK_SEGMENTS` |
| `instance_id` | empty | `VOICE_INTAKE_INSTANCE_ID` |
| `endpoint_silence_ms` | 900 | `VOICE_INTAKE_ENDPOINT_SILENCE_MS` |
| `eager_silence_ms` | 350 | `VOICE_INTAKE_EAGER_SILENCE_MS` |
| `transcriber` | empty | `VOICE_INTAKE_TRANSCRIBER` |
| `no_speech_timeout_ms` | 6000 | `VOICE_INTAKE_NO_SPEECH_TIMEOUT_MS` |
| `maximum_recording_ms` | 300000 | `VOICE_INTAKE_MAXIMUM_RECORDING_MS` |
| `raised_instance_id` | empty: `instance_id` | `VOICE_INTAKE_RAISED_INSTANCE_ID` |
| `raised_model` | empty: `default_model` | `VOICE_INTAKE_RAISED_MODEL` |
| `high_pass_cutoff_hz` | 80 | `VOICE_INTAKE_HIGH_PASS_CUTOFF_HZ` |
| `minimum_segment_mean_speech_probability` | 0.8 | `VOICE_INTAKE_MINIMUM_SEGMENT_MEAN_SPEECH_PROBABILITY` |

These are stored in the database: the environment seeds each once, and
after that `PATCH /api/voice/settings` changes them. A new
`addressee_check_model_role` is checked against model-store's roles, a new
`default_model` against its models, and a new `instance_id` against
llm-bridge-server's instances; when the owner cannot be asked the answer is
502; a new `transcriber` must be a name in `VOICE_INTAKE_TRANSCRIBERS`, and `raised_model` and `raised_instance_id` are checked like `default_model` and `instance_id`. The phone reads `endpoint_silence_ms` and `eager_silence_ms` when it cuts segments itself; for a streaming utterance this service uses them.

Read only from the environment: `VOICE_INTAKE_ADDR` (127.0.0.1:8332),
`VOICE_INTAKE_DATA_DIR`, `VOICE_INTAKE_LLM_BRIDGE_URL`,
`VOICE_INTAKE_MODEL_STORE_URL`, `VOICE_INTAKE_PRINCIPAL_STORE_URL`,
`VOICE_INTAKE_STORES_THROUGH_LLM_BRIDGE` (false; true asks principal-store and
model-store through llm-bridge-server, which holds them once they are absorbed,
at `VOICE_INTAKE_LLM_BRIDGE_URL`'s `/principals/` and `/models/` with the
service token, and refuses to start if either store URL is set too),
`VOICE_INTAKE_TRANSCRIBERS` (name:url pairs,
each url an inference route such as `http://127.0.0.1:<port>/inference`),
`VOICE_INTAKE_SPEECH_DETECTION_URL` (speech-server's address; empty: a
streaming utterance is refused with 503), `VOICE_INTAKE_SESSION_WORKING_DIR` (empty: the
instance's directory), `VOICE_INTAKE_RAISED_EFFORT` (high), and
`LLMBRIDGE_SERVICE_TOKEN` (required). A set `VOICE_INTAKE_` variable that is
not declared stops the start.

### Settings added for turn taking, speed and ultra

| Key | Default | Variable |
|-----|---------|----------|
| `turn_complete_threshold` | 0.5 (0: do not ask the turn detector) | `VOICE_INTAKE_TURN_COMPLETE_THRESHOLD` |
| `turn_check_silence_ms` | 200 | `VOICE_INTAKE_TURN_CHECK_SILENCE_MS` |
| `maximum_turn_silence_ms` | 1200 | `VOICE_INTAKE_MAXIMUM_TURN_SILENCE_MS` |
| `partial_transcript_interval_ms` | 0: never | `VOICE_INTAKE_PARTIAL_TRANSCRIPT_INTERVAL_MS` |
| `backup_transcriber` | empty: none | `VOICE_INTAKE_BACKUP_TRANSCRIBER` |
| `backup_transcriber_delay_ms` | 500 | `VOICE_INTAKE_BACKUP_TRANSCRIBER_DELAY_MS` |
| `default_service_tier` | empty: the provider's own | `VOICE_INTAKE_DEFAULT_SERVICE_TIER` |
| `ultra_instance_id` | empty: `instance_id` | `VOICE_INTAKE_ULTRA_INSTANCE_ID` |
| `ultra_model` | empty: `default_model` | `VOICE_INTAKE_ULTRA_MODEL` |
| `ultra_effort` | ultra | `VOICE_INTAKE_ULTRA_EFFORT` |
| `ultra_service_tier` | empty: the provider's own | `VOICE_INTAKE_ULTRA_SERVICE_TIER` |
| `prepare_waiting_sessions` | true | `VOICE_INTAKE_PREPARE_WAITING_SESSIONS` |
| `briefing_commands` | empty: nobody | `VOICE_INTAKE_BRIEFING_COMMANDS`, from the environment only |

These are stored and changed like the ones above, and checked with the same
owners. Read only from the environment: `VOICE_INTAKE_TURN_DETECTION_URL` (a
speech-server with a turn model; empty: segments end by silence alone) and
`VOICE_INTAKE_POOL_CHECK_INTERVAL_SECONDS` (60; 0 checks the waiting sessions
only when a recording starts).

## Host setup

The unit file sets only the listen address. Put the rest in a host-local
drop-in, `~/.config/systemd/user/voice-intake.service.d/host.conf`, mode 600:
an `EnvironmentFile=` holding `LLMBRIDGE_SERVICE_TOKEN`, the instance and
working directory, `VOICE_INTAKE_TRANSCRIBERS`, `VOICE_INTAKE_TRANSCRIBER` and
`VOICE_INTAKE_SPEECH_DETECTION_URL`, and `VOICE_INTAKE_APP_RELEASE_PUBLISH_TOKEN`
if this host publishes the phone app (*Phone app releases*). A whisper-server is run by the host, not
by this repo.

speech-server (`speech-server/`, its own Go module) links whisper.cpp's
`libparakeet` and `libwhisper` through cgo. `deploy.sh` builds it with
`CGO_CFLAGS` and `CGO_LDFLAGS` from `~/.config/speech-server/build.env`
(headers and libraries of a whisper.cpp build that has Parakeet), and installs
`speech-server.service`, which sets only `SPEECH_SERVER_ADDR`
(127.0.0.1:8335). A drop-in beside it sets `SPEECH_SERVER_PARAKEET_MODEL` (a
ggml Parakeet TDT model), `SPEECH_SERVER_VOICE_ACTIVITY_MODEL` (a ggml Silero
VAD model, ggml-org/whisper-vad), `SPEECH_SERVER_THREADS` and the library path.
Its routes: `POST /inference` (whisper-server's form; answers `text`, `words`
with `start_ms`/`end_ms`, `transcription_ms`), `POST /vad/streams/{id}` (raw
PCM in, `{"window_samples","first_window","probabilities"}` out, state kept per
stream; a new stream's state is cleared, or two streams score the same audio
differently), `DELETE /vad/streams/{id}`, `POST /turn` (raw PCM of a turn and the silence
after it in, `{"turn_complete_probability","inference_ms"}` out; 503 without a
turn model), `GET /health` (with `built_revision`, set only on a binary built
from a sent copy of the source), `GET /settings`.

The turn model is pipecat's Smart Turn v3 (`smart-turn-v3.2-cpu.onnx`, BSD-2),
run by ONNX Runtime 1.31 or later: set `SPEECH_SERVER_TURN_MODEL` and
`SPEECH_SERVER_ONNX_RUNTIME_LIBRARY` (the path of `libonnxruntime.so`) in the
drop-in. `SPEECH_SERVER_USE_GPU=true` runs Parakeet on a graphics card, with a
whisper.cpp built for it (`-DGGML_CUDA=ON`).

A second speech-server may run on a machine with a graphics card. Give each
host's service a port of its own on loopback, carry that port here with ssh,
name both in `VOICE_INTAKE_TRANSCRIBERS`, and set the far one as
`VOICE_INTAKE_TRANSCRIBER` and the near one as
`VOICE_INTAKE_BACKUP_TRANSCRIBER`. `deploy.sh` keeps the far one at the
deployed commit when `~/.config/speech-server/remote.env` sets
`SPEECH_SERVER_REMOTE_HOST` (an ssh destination) and
`SPEECH_SERVER_REMOTE_DIRECTORY` (a folder there, with a `build.env` of its
own); a far machine that cannot be reached is a warning, not a failed deploy.
Run the far one as a system service in a slice of its own with `MemoryMin`,
`CPUWeight` and `IOWeight`. Under the user's services the kernel applies none
of them, and on 2026-12-28 a busy machine dropped the program's code from
memory and took 20 seconds to answer.

The prompt every voice session reads is the project prompt
collection rooted at `VOICE_INTAKE_SESSION_WORKING_DIR`, kept in agent-store
like any other prompt; Claude Code reads its rendered `CLAUDE.md` because the
session starts there.

Sessions are created with type `interactive`, purpose `voice` and origin
`voice-intake`. llm-bridge's purpose registry does not list `voice` yet, so
the bridge stores it and logs a taxonomy notice on each create.

## Phone app releases

The watch app's releases go through the same routes with `?application=watch`
(left out, `phone`), are kept in a table of their own, and count their version
codes separately.

voice-intake serves the phone app's own updates. A build machine on this host
publishes each signed APK with `POST /admin/app/releases`, which keeps the file
in the data directory's `app-releases/`, computes its sha256 and keeps a row
per release forever. The app asks `GET /api/voice/app/releases/latest` through
dash, behind the same sign-in as every other phone route, downloads the APK,
checks the hash and the signing certificate, and installs it. Nothing is
public: the download needs the sign-in cookie, and publishing needs loopback
and the publish token.

```bash
curl -fsS -X POST "http://127.0.0.1:8332/admin/app/releases?version_code=21&version_name=0.6.0&commit=$(git rev-parse --short HEAD)" \
  -H "X-Voice-Intake-Publish-Token: $TOKEN" -H 'Content-Type: application/vnd.android.package-archive' \
  --data-binary @mobile-release.apk
```

## Build, test, deploy

```bash
go test -race ./...
./deploy.sh
```

`deploy.sh` runs the shared deploy gate, the tests, checks the running
service's environment against the declared settings, installs the binary and
unit, restarts the user unit, smoke-checks the routes and the loopback bind,
and records the deploy.

## Contract changes

**Contract v3 (2026-12-28)**, additions only:

- `trigger` takes `dash` (the web chat's microphone) and `watch`.
- `target` takes `{"kind":"transcript_only"}`: the words come back as events and go to no session; no session is taken from the pool and no addressee check runs. In mode `long` it is dictation: each thought is its own segment, and only the person's stop, `no_speech` or `max_duration` ends it. `confirm_before_send` true is 400.
- `POST /api/voice/utterances` takes an optional `depth`, `quick` (the default) or `ultra`, returned on each utterance. `ultra` runs on `ultra_instance_id`, `ultra_model` and `ultra_effort`; it is for target `pool` only. Words that begin or end with "ultra", or say "ultra mode", ask for the same. An ultra question may take up to 45 minutes, and `/events` stays open for it.
- `event: partial_transcript` `{"index","text"}`: the words so far of speech still going on. Each replaces the last, `transcript` replaces them all, and a late subscriber never gets them. Sent only where `partial_transcript_interval_ms` is set, and at a pause the person spoke on from.
- `event: transcript` carries `turn_end` (`detector`, `silence` or `stop`) and `turn_complete_probability` (null when the turn detector did not answer), and so does each streamed segment.
- `event: session_event` has always passed on `stream` events, the reply as it is written; Codex sessions send only those and the final `result`, no `block`. Each session and follow-up now carries `first_text_at_ms`, when the first words of its reply came, and `GET /api/voice/latency` the medians `dispatched_to_first_text` and `speech_end_to_first_text`.
- Each session carries `service_tier`; a segment's `transcriber` names the service that answered, which may be the backup.
- The release routes take `?application=phone|watch`, `phone` when left out. Version codes count separately.
- A replay configuration takes `turn_complete_threshold`, `turn_check_silence_ms`, `maximum_turn_silence_ms` and `service_tier`.
- `GET /api/voice/settings` carries the ten settings of *Settings added for turn taking, speed and ultra*.

**Before that:**

The phone-facing contract is unchanged except for these additions, none of
which a client that ignores unknown fields and events has to handle:

- `event: error` `{"message"}` on the event stream, when a session could not be started, sent to or stopped, so such a failure does not reach the phone as silence.
- The 202 and 200 answers to segments, finish and cancel carry a small JSON body (`utterance_id`, `status`); the audio answer carries `shared_into`.
- `POST /api/voice/utterances/{id}/segments/{index}/audio`: the phone may send a segment's sound instead of its text, and the service transcribes it. Answers as in *Routes*. A transcript with no words uses up the index; a failed transcription does not.
- Each segment in `GET /api/voice/utterances/{id}` carries `source` (`text` or `audio`), and an audio one also `audio_size_bytes`, `audio_duration_ms`, `transcription_started_at_ms`, `transcribed_at_ms`, `transcription_ms` and `transcript_raw`. An audio segment with no words appears with empty `text`.
- `GET /api/voice/latency` takes `group_by=source` and reports two more medians, `transcription` and `speech_end_to_transcribed`.
- Contract v2 (streaming) is implemented as written, with these additions: `POST …/stop` takes the `stop_recording` reasons (`continuation_window_closed`, `no_speech`, `max_duration`) as well as `user` and `reply_playing`, since the phone sends the server's reason back; `audio-stream` answers 409 after `stop`, and 400 for an odd byte count or offset; a streamed segment has source `stream` and carries `detected_speech_start_offset_ms`, `detected_speech_end_offset_ms`, `endpointed_at_ms` and `transcriber`; an utterance carries `audio_streaming`, `audio_format`, `stream_received_bytes`, `stop_recording_reason`, `stop_recording_sent_at_ms`, `stopped_at_ms`, `stopped_at_client_ms`, `stop_reason` and `replay_id`.
- `GET /api/voice/settings` carries seven more fields: `transcriber`, `no_speech_timeout_ms`, `maximum_recording_ms`, `raised_instance_id`, `raised_model`, `high_pass_cutoff_hz` (a whole number) and `minimum_segment_mean_speech_probability` (a number from 0 to 1).
- A streamed segment carries `mean_speech_probability` and `voiced_ms`, and one too weakly heard to transcribe also `dropped_reason`, with empty `text`; its `event: transcript` carries the same `dropped_reason`. A replay configuration takes `high_pass_cutoff_hz` and `minimum_segment_mean_speech_probability`, zero (off) when left out.
- A session in `GET /api/voice/utterances/{id}` carries `working_directory`, `reply_text` and `turn_cost_usd`.
- Replay routes and `GET /api/voice/latency?group_by=configuration`, above. They are for measuring settings, not for the phone.
- `POST /api/voice/utterances` takes an optional `target` (*Targets*, above): `pool` (the default and the behavior before), `new_session`, `session` with `session_id`, or `signal` with `signal_id`; an unknown kind, a missing id or an id on the wrong kind is 400. Each utterance in `GET /api/voice/utterances/{id}` and the list carries `target` as stored, `{"kind":"pool"}` for one made without.
- Confirmation (*Confirmation*, above): `POST /api/voice/utterances` takes an optional `confirm_before_send` (off when left out; `true` holds the words of targets `session`, `signal` and `new_session`; `true` on the pool is 400). The new route `POST /api/voice/utterances/{id}/confirm`, the events `awaiting_confirmation` and `confirmation_ended`, and on each utterance `confirm_before_send`, `confirmation_state` (empty, `awaiting`, `confirmed`, `cancelled` or `expired`), `confirmation_text`, `confirmation_expires_at_ms` and `confirmation_resolved_at_ms`. Until 2026-10-28 the hold was on by default, and a client with no confirm screen had its words held until they expired unsent (app 0.6.2 on `utterance_000341`); it is now off unless asked for.
- `GET /api/voice/app/releases/latest` and `GET /api/voice/app/releases/{version_code}/apk`: the phone app's updates (*Phone app releases*). The time field is `published_at_ms`, epoch milliseconds like every other time here.
- `trigger` takes `keyboard` as well: a question the person typed instead of spoke. The phone creates the utterance (strategy `manual`, no streaming), posts the text as segment 0 and finishes it, so the reply streams on `/events` exactly as a spoken one does, and `GET /api/voice/latency?group_by=trigger` shows typed questions as their own group.
- `GET /api/voice/utterances` takes `detail=record`, which answers each row as the single-utterance route does, with its segments and sessions and their timings, so the phone's status page reads the last twenty in one call. Left out, the rows are as before.
- `GET /api/voice/utterances/{id}` and the list carry more fields than the contract names: the phone's own timestamps beside the server-time ones, the clock skew, audio details, errors and the continuation judgments.
- **One press, one session** (2026-11-25; *How segments are dispatched* and *The addressee check*, above). An utterance to the pool or a new chat session starts one session and sends every later segment into it. What a client sees that it did not before:
  - `decision` comes at once with role `kept`; no session is `separate` any more, and `superseded` only ends a session whose words were withheld and never sent.
  - `event: follow_up` `{"session_id","segment_indexes","text","interrupted_reply"}` for each later segment, and so more than one `result` per session: a client must release each turn's result, not the first per session.
  - `event: not_for_assistant` `{"text","reason","model","expires_at_ms"}`, answered by the existing `confirm` and `cancel` routes and ended by `confirmation_ended`. On each utterance `confirmation_reason` (empty, or `not_for_assistant`) and `addressee_checks`.
  - `stop_recording` and `POST …/stop` take two more reasons, `segment_limit` and `not_for_assistant`. An utterance's `stop_reason` may also be `stop_recording_unanswered` or `audio_stopped_arriving`, which only this service writes.
  - `POST /api/voice/utterances` takes an optional `trigger_detail`, returned on each utterance.
  - Each session carries `follow_ups`.
  - `GET /api/voice/settings` carries `addressee_check_model_role` and `maximum_quick_segments`, and no longer `continuation_judge_model_role`, which no client read. The stored row of that name is left in the database, unused.
  - `done` is never sent while a streamed recording runs, so `stop_recording` always reaches a connected client first.
