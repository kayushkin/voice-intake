-- Every time column is milliseconds since the epoch in the server's clock.
-- A phone timestamp is stored twice: as the phone sent it (*_client_ms) and
-- turned into server time by the clock skew measured on the same request.

CREATE TABLE IF NOT EXISTS utterances (
    sequence                     INTEGER PRIMARY KEY,
    utterance_id                 TEXT NOT NULL UNIQUE,
    client_utterance_id          TEXT NOT NULL,
    principal_id                 TEXT NOT NULL,
    mode                         TEXT NOT NULL,
    strategy                     TEXT NOT NULL,
    trigger                      TEXT NOT NULL,
    speech_started_at_client_ms  INTEGER NOT NULL,
    speech_started_at_ms         INTEGER NOT NULL,
    client_clock_skew_ms         INTEGER NOT NULL,
    received_at_ms               INTEGER NOT NULL,
    ended_at_client_ms           INTEGER,
    ended_at_ms                  INTEGER,
    finished_at_ms               INTEGER,
    finalized_at_ms              INTEGER,
    cancelled_at_ms              INTEGER,
    audio_filename               TEXT NOT NULL DEFAULT '',
    audio_content_type           TEXT NOT NULL DEFAULT '',
    audio_size_bytes             INTEGER NOT NULL DEFAULT 0,
    audio_received_at_ms         INTEGER,
    errors                       TEXT NOT NULL DEFAULT '[]',
    -- What started the trigger, as the phone knows it: for the assistant
    -- trigger, the flags Android gave. Empty when the phone sent none.
    trigger_detail               TEXT NOT NULL DEFAULT '',
    -- Why words are held: empty when the client asked for the hold,
    -- not_for_assistant when the addressee check withheld them.
    confirmation_reason          TEXT NOT NULL DEFAULT '',
    -- Streaming (contract v2): the phone streams PCM and this service ends
    -- the segments. Audio byte 0 is speech_started_at_ms.
    audio_streaming              INTEGER NOT NULL DEFAULT 0,
    audio_format                 TEXT NOT NULL DEFAULT '',
    stream_received_bytes        INTEGER NOT NULL DEFAULT 0,
    stop_recording_reason        TEXT NOT NULL DEFAULT '',
    stop_recording_sent_at_ms    INTEGER,
    stopped_at_client_ms         INTEGER,
    stopped_at_ms                INTEGER,
    stop_reason                  TEXT NOT NULL DEFAULT '',
    -- Set when the utterance is a replay of a stored recording or text.
    replay_id                    TEXT NOT NULL DEFAULT '',
    -- Where the words go: 'pool' (a voice session, split and judged),
    -- 'new_session' (an ordinary chat session), 'session' (the next message
    -- of target_session_id) or 'signal' (the answer to target_signal_id).
    target_kind                  TEXT NOT NULL DEFAULT 'pool',
    target_session_id            TEXT NOT NULL DEFAULT '',
    target_signal_id             TEXT NOT NULL DEFAULT '',
    -- Targets session, signal and new_session hold the joined words until
    -- the person confirms them. confirmation_state: '' (nothing held yet),
    -- 'awaiting', then 'confirmed' (sent), 'cancelled' or 'expired' (never
    -- sent).
    confirm_before_send          INTEGER NOT NULL DEFAULT 0,
    confirmation_state           TEXT NOT NULL DEFAULT '',
    confirmation_text            TEXT NOT NULL DEFAULT '',
    confirmation_expires_at_ms   INTEGER,
    confirmation_resolved_at_ms  INTEGER,
    -- 'quick', or 'ultra' for the strongest model and effort set for it.
    depth                        TEXT NOT NULL DEFAULT 'quick',
    UNIQUE (principal_id, client_utterance_id)
);

CREATE TABLE IF NOT EXISTS segments (
    utterance_id                 TEXT NOT NULL REFERENCES utterances(utterance_id),
    segment_index                INTEGER NOT NULL,
    text                         TEXT NOT NULL,
    speech_ended_at_client_ms    INTEGER NOT NULL,
    speech_ended_at_ms           INTEGER NOT NULL,
    client_clock_skew_ms         INTEGER NOT NULL,
    received_at_ms               INTEGER NOT NULL,
    -- 'text' when the phone sent the words, 'audio' when it sent the sound
    -- and this service had it transcribed. The columns below are for audio.
    source                       TEXT NOT NULL DEFAULT 'text',
    audio_size_bytes             INTEGER,
    audio_duration_ms            INTEGER,
    transcription_started_at_ms  INTEGER,
    transcribed_at_ms            INTEGER,
    transcript_raw               TEXT NOT NULL DEFAULT '',
    -- 'stream' segments: where the detector heard the speech, as offsets
    -- into the streamed audio, and when it decided the speech had ended.
    detected_speech_start_offset_ms INTEGER,
    detected_speech_end_offset_ms   INTEGER,
    endpointed_at_ms             INTEGER,
    transcriber                  TEXT NOT NULL DEFAULT '',
    -- 'stream' segments: the detector's mean speech probability over the
    -- segment, the audio it heard as surely speech, and why a segment too
    -- weakly heard holds no words (it was neither transcribed nor sent).
    mean_speech_probability      REAL,
    voiced_ms                    INTEGER,
    dropped_reason               TEXT NOT NULL DEFAULT '',
    -- 'stream' segments: what ended the segment ('detector', 'silence' or
    -- 'stop'), and the turn detector's last probability that the speaker had
    -- finished, NULL when it did not answer.
    turn_end                     TEXT NOT NULL DEFAULT '',
    turn_complete_probability    REAL,
    PRIMARY KEY (utterance_id, segment_index)
);

-- One row per llm-bridge-server session an utterance sent text to.
CREATE TABLE IF NOT EXISTS utterance_sessions (
    session_id                   TEXT PRIMARY KEY,
    utterance_id                 TEXT NOT NULL REFERENCES utterances(utterance_id),
    segment_indexes              TEXT NOT NULL,
    text                         TEXT NOT NULL,
    role                         TEXT NOT NULL,
    pooled                       INTEGER NOT NULL,
    pooled_session_state         TEXT NOT NULL DEFAULT '',
    effort                       TEXT NOT NULL,
    model                        TEXT NOT NULL,
    instance_id                  TEXT NOT NULL,
    dispatch_started_at_ms       INTEGER NOT NULL,
    dispatched_at_ms             INTEGER,
    first_block_at_ms            INTEGER,
    result_at_ms                 INTEGER,
    stopped_at_ms                INTEGER,
    stop_reason                  TEXT NOT NULL DEFAULT '',
    error                        TEXT NOT NULL DEFAULT '',
    working_directory            TEXT NOT NULL DEFAULT '',
    reply_text                   TEXT NOT NULL DEFAULT '',
    turn_cost_usd                REAL,
    -- When the first words of the reply arrived, as a stream delta or a
    -- text block, whichever came first. A Codex session sends no block, so
    -- first_block_at_ms is NULL for it.
    first_text_at_ms             INTEGER,
    -- The provider's speed tier asked for; empty for its default.
    service_tier                 TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS utterance_sessions_by_utterance ON utterance_sessions(utterance_id);

CREATE TABLE IF NOT EXISTS decisions (
    sequence                     INTEGER PRIMARY KEY,
    utterance_id                 TEXT NOT NULL REFERENCES utterances(utterance_id),
    session_id                   TEXT NOT NULL,
    role                         TEXT NOT NULL,
    reason                       TEXT NOT NULL,
    decided_at_ms                INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS decisions_by_utterance ON decisions(utterance_id);

-- One row per question put to the continuation judge, which chose between
-- sessions until one press became one session. Kept as history; nothing
-- writes it now.
CREATE TABLE IF NOT EXISTS continuation_judgments (
    sequence                     INTEGER PRIMARY KEY,
    utterance_id                 TEXT NOT NULL REFERENCES utterances(utterance_id),
    segment_index                INTEGER NOT NULL,
    earlier_text                 TEXT NOT NULL,
    new_text                     TEXT NOT NULL,
    continues                    INTEGER,
    reason                       TEXT NOT NULL DEFAULT '',
    model                        TEXT NOT NULL DEFAULT '',
    model_role                   TEXT NOT NULL,
    started_at_ms                INTEGER NOT NULL,
    duration_ms                  INTEGER NOT NULL,
    error                        TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS continuation_judgments_by_utterance ON continuation_judgments(utterance_id);

-- Sessions started ahead of speech. A row is taken by at most one utterance.
CREATE TABLE IF NOT EXISTS pooled_sessions (
    session_id                   TEXT PRIMARY KEY,
    principal_id                 TEXT NOT NULL,
    instance_id                  TEXT NOT NULL,
    effort                       TEXT NOT NULL,
    model                        TEXT NOT NULL,
    working_directory            TEXT NOT NULL,
    created_at_ms                INTEGER NOT NULL,
    taken_at_ms                  INTEGER,
    taken_by_utterance_id        TEXT NOT NULL DEFAULT '',
    released_at_ms               INTEGER,
    release_reason               TEXT NOT NULL DEFAULT '',
    service_tier                 TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS stored_settings (
    key                          TEXT PRIMARY KEY,
    value                        TEXT NOT NULL
);

-- Recordings kept for replay, with the known words and the true end of
-- speech, which endpoint delay is measured against.
CREATE TABLE IF NOT EXISTS replay_recordings (
    sequence                     INTEGER PRIMARY KEY,
    recording_id                 TEXT NOT NULL UNIQUE,
    filename                     TEXT NOT NULL,
    expected_text                TEXT NOT NULL,
    duration_ms                  INTEGER NOT NULL,
    true_speech_end_ms           INTEGER NOT NULL,
    true_speech_end_source       TEXT NOT NULL,
    words                        TEXT NOT NULL DEFAULT '[]',
    created_at_ms                INTEGER NOT NULL
);

-- A named way to run a replay: detector, transcriber, and where the text
-- goes.
CREATE TABLE IF NOT EXISTS replay_configurations (
    sequence                     INTEGER PRIMARY KEY,
    configuration_id             TEXT NOT NULL UNIQUE,
    name                         TEXT NOT NULL,
    detector                     TEXT NOT NULL,
    endpoint_silence_ms          INTEGER NOT NULL,
    transcriber                  TEXT NOT NULL,
    dispatch                     TEXT NOT NULL,
    instance_id                  TEXT NOT NULL DEFAULT '',
    model                        TEXT NOT NULL DEFAULT '',
    effort                       TEXT NOT NULL DEFAULT '',
    working_directory            TEXT NOT NULL DEFAULT '',
    prompt_variant               TEXT NOT NULL DEFAULT '',
    warm_session                 INTEGER NOT NULL DEFAULT 0,
    max_budget_usd               REAL NOT NULL DEFAULT 0,
    created_at_ms                INTEGER NOT NULL,
    -- 0: no high-pass filter, and every segment transcribed.
    high_pass_cutoff_hz          INTEGER NOT NULL DEFAULT 0,
    minimum_segment_mean_speech_probability REAL NOT NULL DEFAULT 0,
    -- 0: the turn detector is not asked.
    turn_complete_threshold      REAL NOT NULL DEFAULT 0,
    turn_check_silence_ms        INTEGER NOT NULL DEFAULT 0,
    maximum_turn_silence_ms      INTEGER NOT NULL DEFAULT 0,
    service_tier                 TEXT NOT NULL DEFAULT ''
);

-- One replay: a recording or a text run once under a configuration.
CREATE TABLE IF NOT EXISTS replays (
    sequence                     INTEGER PRIMARY KEY,
    replay_id                    TEXT NOT NULL UNIQUE,
    configuration_id             TEXT NOT NULL REFERENCES replay_configurations(configuration_id),
    recording_id                 TEXT NOT NULL DEFAULT '',
    text                         TEXT NOT NULL DEFAULT '',
    utterance_id                 TEXT NOT NULL DEFAULT '',
    started_at_ms                INTEGER NOT NULL,
    finished_at_ms               INTEGER,
    -- dispatch 'oneshot': one model call with no session.
    oneshot_started_at_ms        INTEGER,
    oneshot_answered_at_ms       INTEGER,
    oneshot_model                TEXT NOT NULL DEFAULT '',
    oneshot_text                 TEXT NOT NULL DEFAULT '',
    error                        TEXT NOT NULL DEFAULT ''
);

-- The phone app's published builds, one row per version code, kept forever.
-- The APK lies in the data directory's app-releases/ under filename.
CREATE TABLE IF NOT EXISTS app_releases (
    version_code     INTEGER PRIMARY KEY,
    version_name     TEXT NOT NULL,
    commit_sha       TEXT NOT NULL,
    sha256           TEXT NOT NULL,
    size_bytes       INTEGER NOT NULL,
    filename         TEXT NOT NULL,
    published_at_ms  INTEGER NOT NULL
);

-- The watch app's published builds, as app_releases is for the phone's.
-- Version codes count separately.
CREATE TABLE IF NOT EXISTS watch_app_releases (
    version_code     INTEGER PRIMARY KEY,
    version_name     TEXT NOT NULL,
    commit_sha       TEXT NOT NULL,
    sha256           TEXT NOT NULL,
    size_bytes       INTEGER NOT NULL,
    filename         TEXT NOT NULL,
    published_at_ms  INTEGER NOT NULL
);

-- A later message sent into an utterance's one session: a segment spoken
-- after the first, or the words the person sent anyway after the addressee
-- check withheld them. The session's own row keeps the first message and its
-- timings; each later turn's are here.
CREATE TABLE IF NOT EXISTS session_follow_ups (
    sequence                     INTEGER PRIMARY KEY,
    utterance_id                 TEXT NOT NULL REFERENCES utterances(utterance_id),
    session_id                   TEXT NOT NULL,
    segment_indexes              TEXT NOT NULL,
    text                         TEXT NOT NULL,
    -- 1 when the session's earlier turn had not finished and was interrupted.
    interrupted_reply            INTEGER NOT NULL,
    sent_at_ms                   INTEGER NOT NULL,
    first_block_at_ms            INTEGER,
    result_at_ms                 INTEGER,
    reply_text                   TEXT NOT NULL DEFAULT '',
    turn_cost_usd                REAL,
    error                        TEXT NOT NULL DEFAULT '',
    first_text_at_ms             INTEGER
);
CREATE INDEX IF NOT EXISTS session_follow_ups_by_utterance ON session_follow_ups(utterance_id);

-- One row per question put to the addressee check: were the words so far
-- meant for the assistant? for_assistant is NULL when the check failed.
CREATE TABLE IF NOT EXISTS addressee_checks (
    sequence                     INTEGER PRIMARY KEY,
    utterance_id                 TEXT NOT NULL REFERENCES utterances(utterance_id),
    text                         TEXT NOT NULL,
    for_assistant                INTEGER,
    reason                       TEXT NOT NULL DEFAULT '',
    model                        TEXT NOT NULL DEFAULT '',
    model_role                   TEXT NOT NULL,
    started_at_ms                INTEGER NOT NULL,
    duration_ms                  INTEGER NOT NULL,
    error                        TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS addressee_checks_by_utterance ON addressee_checks(utterance_id);
