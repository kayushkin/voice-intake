package voiceintake

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/kayushkin/llm-bridge/msg"
	"github.com/kayushkin/llm-bridge/servicesettings"
)

// ServiceName is this service's name in its own settings description.
const ServiceName = "voice-intake"

// OwnedEnvironmentVariablePrefix is the prefix of the variables that are this
// service's alone. A set variable carrying it that SettingDefinitions does not
// declare stops the service from starting.
const OwnedEnvironmentVariablePrefix = "VOICE_INTAKE_"

// Keys of the deploy settings, read from the environment at start.
const (
	SettingListenAddress           = "listen_address"
	SettingDataDirectory           = "data_directory"
	SettingLLMBridgeURL            = "llm_bridge_url"
	SettingLLMBridgeServiceToken   = "llm_bridge_service_token"
	SettingModelStoreURL           = "model_store_url"
	SettingPrincipalStoreURL       = "principal_store_url"
	SettingStoresThroughLLMBridge  = "stores_through_llm_bridge"
	SettingSessionWorkingDirectory = "session_working_directory"
	SettingRaisedEffort            = "raised_effort"
	SettingTranscribers            = "transcribers"
	SettingBriefingCommands        = "briefing_commands"
	SettingSpeechDetectionURL      = "speech_detection_url"
	SettingAppReleasePublishToken  = "app_release_publish_token"
	SettingTurnDetectionURL        = "turn_detection_url"
	SettingPoolCheckInterval       = "pool_check_interval_seconds"
)

// Keys of the settings the phone and the operator read and change through
// GET and PATCH /api/voice/settings. Each key is the contract's field name.
const (
	SettingPoolSize                            = "pool_size"
	SettingContinuationWindowMilliseconds      = "continuation_window_ms"
	SettingDefaultEffort                       = "default_effort"
	SettingDefaultModel                        = "default_model"
	SettingEffortRaisingPhrases                = "effort_raising_phrases"
	SettingAddresseeCheckModelRole             = "addressee_check_model_role"
	SettingMaximumQuickSegments                = "maximum_quick_segments"
	SettingInstanceID                          = "instance_id"
	SettingEndpointSilenceMilliseconds         = "endpoint_silence_ms"
	SettingEagerSilenceMilliseconds            = "eager_silence_ms"
	SettingTranscriber                         = "transcriber"
	SettingNoSpeechTimeoutMilliseconds         = "no_speech_timeout_ms"
	SettingMaximumRecordingMilliseconds        = "maximum_recording_ms"
	SettingRaisedInstanceID                    = "raised_instance_id"
	SettingRaisedModel                         = "raised_model"
	SettingHighPassCutoffHertz                 = "high_pass_cutoff_hz"
	SettingMinimumSegmentMeanSpeechProbability = "minimum_segment_mean_speech_probability"
	SettingTurnCompleteThreshold               = "turn_complete_threshold"
	SettingTurnCheckSilenceMilliseconds        = "turn_check_silence_ms"
	SettingMaximumTurnSilenceMilliseconds      = "maximum_turn_silence_ms"
	SettingPartialTranscriptIntervalMs         = "partial_transcript_interval_ms"
	SettingBackupTranscriber                   = "backup_transcriber"
	SettingBackupTranscriberDelayMilliseconds  = "backup_transcriber_delay_ms"
	SettingDefaultServiceTier                  = "default_service_tier"
	SettingUltraInstanceID                     = "ultra_instance_id"
	SettingUltraModel                          = "ultra_model"
	SettingUltraEffort                         = "ultra_effort"
	SettingUltraServiceTier                    = "ultra_service_tier"
	SettingPrepareWaitingSessions              = "prepare_waiting_sessions"
)

// DefaultListenAddress is where the service listens with nothing set.
// Loopback, deliberately: the service trusts X-Principal-Id from loopback.
const DefaultListenAddress = "127.0.0.1:8332"

// DefaultDataDir is where the database lives when nothing says otherwise.
func DefaultDataDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		home = "."
	}
	return filepath.Join(home, ".config", "voice-intake")
}

// SettingDefinitions declares every environment variable the service reads,
// once.
func SettingDefinitions() []servicesettings.Definition {
	wiring, path, secret, behavior := msg.ServiceSettingKindWiring, msg.ServiceSettingKindPath, msg.ServiceSettingKindSecret, msg.ServiceSettingKindBehavior
	text, integer, list, role := msg.ServiceSettingValueTypeString, msg.ServiceSettingValueTypeInteger, msg.ServiceSettingValueTypeStringList, msg.ServiceSettingValueTypeModelRole
	return []servicesettings.Definition{
		{Key: SettingListenAddress, EnvironmentVariable: "VOICE_INTAKE_ADDR", Kind: wiring, ValueType: text, Default: DefaultListenAddress,
			Description: "The address the HTTP server listens on. Keep it on loopback: X-Principal-Id is trusted only from loopback."},
		{Key: SettingDataDirectory, EnvironmentVariable: "VOICE_INTAKE_DATA_DIR", Kind: path, ValueType: text, Default: DefaultDataDir(),
			Description: "The directory that holds voice-intake.db and the audio the phone uploads."},
		{Key: SettingLLMBridgeURL, EnvironmentVariable: "VOICE_INTAKE_LLM_BRIDGE_URL", Kind: wiring, ValueType: text, Default: "http://127.0.0.1:8160",
			Description: "Where llm-bridge-server answers: sessions are created, sent to, stopped and streamed there, and the addressee check is asked through its POST /oneshot."},
		{Key: SettingLLMBridgeServiceToken, EnvironmentVariable: "LLMBRIDGE_SERVICE_TOKEN", Kind: secret, ValueType: text, Required: true,
			Description: "llm-bridge-server's service token, sent as X-LLM-Bridge-Service-Token, with X-Principal-Id naming the person when a session is created for them."},
		{Key: SettingModelStoreURL, EnvironmentVariable: "VOICE_INTAKE_MODEL_STORE_URL", Kind: wiring, ValueType: text, Default: "http://127.0.0.1:8155",
			Description: "Where model-store answers: a new addressee_check_model_role is checked against its roles and a new default_model against its models."},
		{Key: SettingPrincipalStoreURL, EnvironmentVariable: "VOICE_INTAKE_PRINCIPAL_STORE_URL", Kind: wiring, ValueType: text, Default: "http://127.0.0.1:8314",
			Description: "Where principal-store answers: every X-Principal-Id, and every person whose pool is filled at start, must be an enabled principal there."},
		{Key: SettingStoresThroughLLMBridge, EnvironmentVariable: "VOICE_INTAKE_STORES_THROUGH_LLM_BRIDGE", Kind: wiring, ValueType: msg.ServiceSettingValueTypeBoolean, Default: "false",
			Description: "True: principal-store and model-store are asked through llm-bridge-server, which holds them once they are absorbed, at llm_bridge_url's /principals/ and /models/ with the service token, and principal_store_url and model_store_url must be left unset. False: each is asked at its own URL with no credential."},
		{Key: SettingSessionWorkingDirectory, EnvironmentVariable: "VOICE_INTAKE_SESSION_WORKING_DIR", Kind: path, ValueType: text,
			Description: "The working directory of every voice session. The prompt a voice session reads is the project prompt collection rooted here. Empty leaves the instance's own directory."},
		{Key: SettingTranscribers, EnvironmentVariable: "VOICE_INTAKE_TRANSCRIBERS", Kind: wiring, ValueType: msg.ServiceSettingValueTypeStringMap,
			Description: "Transcription services by name, as name:url pairs separated by commas, each url the inference route of a whisper.cpp whisper-server or of speech-server (which also returns word times), for example parakeet:http://127.0.0.1:<port>/inference. The transcriber setting picks the one live speech uses; a replay configuration names its own."},
		{Key: SettingSpeechDetectionURL, EnvironmentVariable: "VOICE_INTAKE_SPEECH_DETECTION_URL", Kind: wiring, ValueType: text,
			Description: "Where speech-server answers, for example http://127.0.0.1:<port>: streamed audio is scored there by its Silero voice activity detector. Empty: streaming utterances are refused with 503."},
		{Key: SettingTurnDetectionURL, EnvironmentVariable: "VOICE_INTAKE_TURN_DETECTION_URL", Kind: wiring, ValueType: text,
			Description: "Where a speech-server with a turn model answers POST /turn, for example http://127.0.0.1:<port>: whether a speaker who went quiet has finished. Empty: segments end by silence alone."},
		{Key: SettingBriefingCommands, EnvironmentVariable: "VOICE_INTAKE_BRIEFING_COMMANDS", Kind: wiring, ValueType: msg.ServiceSettingValueTypeStringMap,
			Description: "Per person, a program that prints facts worth having to hand when they speak, such as their calendar, as principal_id:path pairs separated by commas. Its output goes into each session waiting for that person, after the preparation message; prepare_waiting_sessions must be on. It runs with no arguments and none of this service's secrets. Empty: no one is briefed."},
		{Key: SettingPoolCheckInterval, EnvironmentVariable: "VOICE_INTAKE_POOL_CHECK_INTERVAL_SECONDS", Kind: behavior, ValueType: integer, Default: "60",
			Description: "How often the waiting sessions are checked and the ones the bridge has stopped are replaced, so that one is ready before a recording starts. Zero: they are checked only when a recording starts."},
		{Key: SettingAppReleasePublishToken, EnvironmentVariable: "VOICE_INTAKE_APP_RELEASE_PUBLISH_TOKEN", Kind: secret, ValueType: text,
			Description: "The token POST /admin/app/releases demands in X-Voice-Intake-Publish-Token, to publish a build of the phone app. Empty: publishing answers 503."},
		{Key: SettingRaisedEffort, EnvironmentVariable: "VOICE_INTAKE_RAISED_EFFORT", Kind: behavior, ValueType: text, Default: "high",
			Description: "The effort a session runs at when its text contains one of effort_raising_phrases."},

		{Key: SettingPoolSize, EnvironmentVariable: "VOICE_INTAKE_POOL_SIZE", Kind: behavior, ValueType: integer, Default: "1", Editable: true,
			Description: "How many started sessions to keep ready per person, so the first segment of an utterance goes to a running session."},
		{Key: SettingContinuationWindowMilliseconds, EnvironmentVariable: "VOICE_INTAKE_CONTINUATION_WINDOW_MS", Kind: behavior, ValueType: integer, Default: "8000", Editable: true,
			Description: "How long a quick recording waits for more speech after a segment's speech end. A streamed recording is told to stop (stop_recording, reason continuation_window_closed) when it passes; for segments the phone cuts itself, the utterance becomes final."},
		{Key: SettingDefaultEffort, EnvironmentVariable: "VOICE_INTAKE_DEFAULT_EFFORT", Kind: behavior, ValueType: text, Default: "low", Editable: true,
			Description: "The effort a voice session runs at unless its text raises it."},
		{Key: SettingDefaultModel, EnvironmentVariable: "VOICE_INTAKE_DEFAULT_MODEL", Kind: behavior, ValueType: text, Editable: true,
			Description: "The model a voice session runs on, by model-store id. Empty leaves the harness default."},
		{Key: SettingEffortRaisingPhrases, EnvironmentVariable: "VOICE_INTAKE_EFFORT_RAISING_PHRASES", Kind: behavior, ValueType: list, Default: "think hard,think carefully,take your time", Editable: true,
			Description: "Phrases that, found in a session's text without regard to case, start it at raised_effort instead of default_effort."},
		{Key: SettingAddresseeCheckModelRole, EnvironmentVariable: "VOICE_INTAKE_ADDRESSEE_CHECK_MODEL_ROLE", Kind: behavior, ValueType: role, Default: "efficient", Editable: true,
			Description: "The model-store role asked, beside the session, whether the words heard so far were meant for the assistant. When it says no, the session is interrupted, the recording is told to stop and the words wait for the person to send them anyway."},
		{Key: SettingMaximumQuickSegments, EnvironmentVariable: "VOICE_INTAKE_MAXIMUM_QUICK_SEGMENTS", Kind: behavior, ValueType: integer, Default: "5", Editable: true,
			Description: "How many segments of speech one quick recording may send. A streamed recording is told to stop (stop_recording, reason segment_limit) when the last of them ends; segments the phone cuts itself are not sent past it. Zero: no limit."},
		{Key: SettingInstanceID, EnvironmentVariable: "VOICE_INTAKE_INSTANCE_ID", Kind: behavior, ValueType: text, Editable: true,
			Description: "The llm-bridge-server instance voice sessions start on; its harness type is read from the bridge."},
		{Key: SettingEndpointSilenceMilliseconds, EnvironmentVariable: "VOICE_INTAKE_ENDPOINT_SILENCE_MS", Kind: behavior, ValueType: integer, Default: "900", Editable: true,
			Description: "The silence that ends a segment under the endpoint strategy: read by the phone when it cuts segments itself, and used by this service's detector when the phone streams its audio."},
		{Key: SettingEagerSilenceMilliseconds, EnvironmentVariable: "VOICE_INTAKE_EAGER_SILENCE_MS", Kind: behavior, ValueType: integer, Default: "350", Editable: true,
			Description: "The silence that ends a segment under the eager strategy, read by the phone or used by this service's detector as for endpoint_silence_ms."},
		{Key: SettingTranscriber, EnvironmentVariable: "VOICE_INTAKE_TRANSCRIBER", Kind: behavior, ValueType: text, Editable: true,
			Description: "The name, in transcribers, of the transcription service live speech uses. Empty: audio is refused with 503."},
		{Key: SettingNoSpeechTimeoutMilliseconds, EnvironmentVariable: "VOICE_INTAKE_NO_SPEECH_TIMEOUT_MS", Kind: behavior, ValueType: integer, Default: "6000", Editable: true,
			Description: "A streamed recording with no speech in this much audio is told to stop (stop_recording, reason no_speech)."},
		{Key: SettingMaximumRecordingMilliseconds, EnvironmentVariable: "VOICE_INTAKE_MAXIMUM_RECORDING_MS", Kind: behavior, ValueType: integer, Default: "300000", Editable: true,
			Description: "A streamed recording is told to stop (stop_recording, reason max_duration) once this much audio has arrived."},
		{Key: SettingRaisedInstanceID, EnvironmentVariable: "VOICE_INTAKE_RAISED_INSTANCE_ID", Kind: behavior, ValueType: text, Editable: true,
			Description: "The llm-bridge-server instance a long-mode utterance, or a text holding an effort-raising phrase, starts its session on. Empty: instance_id."},
		{Key: SettingRaisedModel, EnvironmentVariable: "VOICE_INTAKE_RAISED_MODEL", Kind: behavior, ValueType: text, Editable: true,
			Description: "The model, by model-store id, of a long-mode utterance or a text holding an effort-raising phrase. Empty: default_model."},
		{Key: SettingHighPassCutoffHertz, EnvironmentVariable: "VOICE_INTAKE_HIGH_PASS_CUTOFF_HZ", Kind: behavior, ValueType: integer, Default: "80", Editable: true,
			Description: "Streamed audio and posted segment audio pass a second-order high-pass filter with this cutoff, in hertz, before the speech detector and the transcriber hear it, to cut the rumble of wind and handling. The recording shared into sessions is left as it was. Zero: no filter."},
		{Key: SettingMinimumSegmentMeanSpeechProbability, EnvironmentVariable: "VOICE_INTAKE_MINIMUM_SEGMENT_MEAN_SPEECH_PROBABILITY", Kind: behavior, ValueType: msg.ServiceSettingValueTypeDecimal, Default: "0.8", Editable: true,
			Description: "A streamed segment whose mean Silero speech probability, over the windows the detector counted as its speech, is below this is kept with no words and its reason, and is neither transcribed nor sent: noise the detector half-heard as speech. Zero: every segment is transcribed."},
		{Key: SettingTurnCompleteThreshold, EnvironmentVariable: "VOICE_INTAKE_TURN_COMPLETE_THRESHOLD", Kind: behavior, ValueType: msg.ServiceSettingValueTypeDecimal, Default: "0.5", Editable: true,
			Description: "The turn detector's probability from which a speaker who went quiet has finished, and their segment ends at once. Zero: the detector is not asked, and segments end by silence alone."},
		{Key: SettingTurnCheckSilenceMilliseconds, EnvironmentVariable: "VOICE_INTAKE_TURN_CHECK_SILENCE_MS", Kind: behavior, ValueType: integer, Default: "200", Editable: true,
			Description: "The silence after which the turn detector is asked, and again after each further such silence. The speech so far is transcribed at the same moment, so its words are ready if the segment ends there."},
		{Key: SettingMaximumTurnSilenceMilliseconds, EnvironmentVariable: "VOICE_INTAKE_MAXIMUM_TURN_SILENCE_MS", Kind: behavior, ValueType: integer, Default: "1200", Editable: true,
			Description: "The silence that ends a segment even though the turn detector says the speaker has not finished. Until the detector has answered, and when it fails, endpoint_silence_ms ends it instead."},
		{Key: SettingPartialTranscriptIntervalMs, EnvironmentVariable: "VOICE_INTAKE_PARTIAL_TRANSCRIPT_INTERVAL_MS", Kind: behavior, ValueType: integer, Default: "0", Editable: true,
			Description: "How often, in audio time, the words so far are transcribed and sent as partial_transcript while a person speaks. Zero: never. Set it, to 700 say, only where the transcriber runs on a graphics card: on a processor it would keep the words that count waiting."},
		{Key: SettingBackupTranscriber, EnvironmentVariable: "VOICE_INTAKE_BACKUP_TRANSCRIBER", Kind: behavior, ValueType: text, Editable: true,
			Description: "The name, in transcribers, of a second service that gets the same live speech when the first has failed, or has not answered within backup_transcriber_delay_ms. The first answer is used, and the segment names who gave it. Empty: none."},
		{Key: SettingBackupTranscriberDelayMilliseconds, EnvironmentVariable: "VOICE_INTAKE_BACKUP_TRANSCRIBER_DELAY_MS", Kind: behavior, ValueType: integer, Default: "500", Editable: true,
			Description: "How long the transcriber has to answer before backup_transcriber is asked too."},
		{Key: SettingDefaultServiceTier, EnvironmentVariable: "VOICE_INTAKE_DEFAULT_SERVICE_TIER", Kind: behavior, ValueType: text, Editable: true,
			Description: "The provider's speed tier for a voice session, passed to the harness as service_tier; for Codex, priority is its Fast tier, which costs more of the plan. Empty: the provider's own default."},
		{Key: SettingUltraInstanceID, EnvironmentVariable: "VOICE_INTAKE_ULTRA_INSTANCE_ID", Kind: behavior, ValueType: text, Editable: true,
			Description: "The llm-bridge-server instance an ultra question starts its session on: one sent with depth ultra, or whose words ask for ultra. Empty: instance_id."},
		{Key: SettingUltraModel, EnvironmentVariable: "VOICE_INTAKE_ULTRA_MODEL", Kind: behavior, ValueType: text, Editable: true,
			Description: "The model, by model-store id, of an ultra question. Empty: default_model."},
		{Key: SettingUltraEffort, EnvironmentVariable: "VOICE_INTAKE_ULTRA_EFFORT", Kind: behavior, ValueType: text, Default: "ultra", Editable: true,
			Description: "The effort of an ultra question. Codex's ultra is its highest reasoning with work handed to subagents."},
		{Key: SettingUltraServiceTier, EnvironmentVariable: "VOICE_INTAKE_ULTRA_SERVICE_TIER", Kind: behavior, ValueType: text, Editable: true,
			Description: "default_service_tier for an ultra question's session. Empty: the provider's own default."},
		{Key: SettingPrepareWaitingSessions, EnvironmentVariable: "VOICE_INTAKE_PREPARE_WAITING_SESSIONS", Kind: behavior, ValueType: msg.ServiceSettingValueTypeBoolean, Default: "true", Editable: true,
			Description: "Send each waiting session one short message before anyone speaks, so that its model has read the instructions by then. It saves 2 to 4 seconds of silence on the first answer, and shows in the chat as the conversation's first exchange."},
	}
}

// AbsorbedStoreEndpoints is where principal-store and model-store answer, and
// the llm-bridge-server service token to send them, empty when they are asked
// directly. Every path either store is asked for is the same in both places:
// the bridge serves principal-store's /principals/{id} at
// /principals/principals/{id} and model-store's /api/roles at
// /models/api/roles.
type AbsorbedStoreEndpoints struct {
	PrincipalStoreURL string
	ModelStoreURL     string
	ServiceToken      string
}

// AbsorbedStoreEndpointsFrom reads stores_through_llm_bridge. With it on, a
// store URL set as well is an error: it would be ignored, and whoever set it
// believes it is in force.
func AbsorbedStoreEndpointsFrom(registry *servicesettings.Registry) (AbsorbedStoreEndpoints, error) {
	if !registry.Boolean(SettingStoresThroughLLMBridge) {
		return AbsorbedStoreEndpoints{
			PrincipalStoreURL: strings.TrimRight(registry.String(SettingPrincipalStoreURL), "/"),
			ModelStoreURL:     strings.TrimRight(registry.String(SettingModelStoreURL), "/"),
		}, nil
	}
	var setAlongside []string
	for _, setting := range registry.Describe().Settings {
		if (setting.Key == SettingPrincipalStoreURL || setting.Key == SettingModelStoreURL) && setting.Source == msg.ServiceSettingSourceEnvironment {
			setAlongside = append(setAlongside, setting.EnvironmentVariable)
		}
	}
	if len(setAlongside) > 0 {
		return AbsorbedStoreEndpoints{}, fmt.Errorf("VOICE_INTAKE_STORES_THROUGH_LLM_BRIDGE is true and %s is set too, which it would ignore: unset it", strings.Join(setAlongside, " and "))
	}
	serviceToken := registry.String(SettingLLMBridgeServiceToken)
	if serviceToken == "" {
		return AbsorbedStoreEndpoints{}, fmt.Errorf("VOICE_INTAKE_STORES_THROUGH_LLM_BRIDGE is true and LLMBRIDGE_SERVICE_TOKEN is empty, and llm-bridge-server answers its store routes only to a credential")
	}
	bridgeURL := strings.TrimRight(registry.String(SettingLLMBridgeURL), "/")
	return AbsorbedStoreEndpoints{
		PrincipalStoreURL: bridgeURL + "/principals",
		ModelStoreURL:     bridgeURL + "/models",
		ServiceToken:      serviceToken,
	}, nil
}

// NewSettingsRegistry reads this service's settings from environment.
func NewSettingsRegistry(environment servicesettings.Environment) (*servicesettings.Registry, error) {
	return servicesettings.New(ServiceName, []string{OwnedEnvironmentVariablePrefix}, SettingDefinitions(), environment)
}

// voiceSettingKeys are the fields of GET and PATCH /api/voice/settings, in the
// contract's order.
var voiceSettingKeys = []string{
	SettingPoolSize, SettingContinuationWindowMilliseconds, SettingDefaultEffort, SettingDefaultModel,
	SettingEffortRaisingPhrases, SettingAddresseeCheckModelRole, SettingMaximumQuickSegments, SettingInstanceID,
	SettingEndpointSilenceMilliseconds, SettingEagerSilenceMilliseconds,
	SettingTranscriber, SettingNoSpeechTimeoutMilliseconds, SettingMaximumRecordingMilliseconds,
	SettingRaisedInstanceID, SettingRaisedModel,
	SettingHighPassCutoffHertz, SettingMinimumSegmentMeanSpeechProbability,
	SettingTurnCompleteThreshold, SettingTurnCheckSilenceMilliseconds, SettingMaximumTurnSilenceMilliseconds,
	SettingPartialTranscriptIntervalMs, SettingBackupTranscriber, SettingBackupTranscriberDelayMilliseconds,
	SettingDefaultServiceTier, SettingUltraInstanceID, SettingUltraModel, SettingUltraEffort,
	SettingUltraServiceTier, SettingPrepareWaitingSessions,
}

func voiceSettingValueType(key string) msg.ServiceSettingValueType {
	for _, definition := range SettingDefinitions() {
		if definition.Key == key {
			return definition.ValueType
		}
	}
	panic("voice-intake: no definition for setting " + key)
}

// VoiceSettings is GET /api/voice/settings: each field typed as JSON, not as
// the registry's text.
func VoiceSettings(registry *servicesettings.Registry) map[string]any {
	answer := make(map[string]any, len(voiceSettingKeys))
	for _, key := range voiceSettingKeys {
		switch voiceSettingValueType(key) {
		case msg.ServiceSettingValueTypeInteger:
			answer[key] = registry.Integer(key)
		case msg.ServiceSettingValueTypeStringList:
			phrases := registry.StringList(key)
			if phrases == nil {
				phrases = []string{}
			}
			answer[key] = phrases
		case msg.ServiceSettingValueTypeModelRole:
			answer[key] = registry.ModelRole(key)
		case msg.ServiceSettingValueTypeDecimal:
			answer[key] = registry.Decimal(key)
		case msg.ServiceSettingValueTypeBoolean:
			answer[key] = registry.Boolean(key)
		default:
			answer[key] = registry.String(key)
		}
	}
	return answer
}

// voiceSettingsPatch turns a PATCH body into registry text per key. Any field
// the contract does not name, and any value of the wrong JSON type, is an
// error, and then nothing is written.
func voiceSettingsPatch(body []byte) (map[string]string, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil, fmt.Errorf("body must be a JSON object: %v", err)
	}
	known := make(map[string]bool, len(voiceSettingKeys))
	for _, key := range voiceSettingKeys {
		known[key] = true
	}
	changes := make(map[string]string, len(fields))
	for key, raw := range fields {
		if !known[key] {
			return nil, fmt.Errorf("unknown field %q; the fields are %s", key, strings.Join(voiceSettingKeys, ", "))
		}
		switch voiceSettingValueType(key) {
		case msg.ServiceSettingValueTypeInteger:
			var number int
			if err := json.Unmarshal(raw, &number); err != nil || number < 0 {
				return nil, fmt.Errorf("%s must be a whole number of zero or more, got %s", key, raw)
			}
			changes[key] = strconv.Itoa(number)
		case msg.ServiceSettingValueTypeDecimal:
			var number float64
			if err := json.Unmarshal(raw, &number); err != nil || number < 0 || number > 1 {
				return nil, fmt.Errorf("%s must be a number from 0 to 1, got %s", key, raw)
			}
			changes[key] = strconv.FormatFloat(number, 'f', -1, 64)
		case msg.ServiceSettingValueTypeBoolean:
			var on bool
			if err := json.Unmarshal(raw, &on); err != nil {
				return nil, fmt.Errorf("%s must be true or false, got %s", key, raw)
			}
			changes[key] = strconv.FormatBool(on)
		case msg.ServiceSettingValueTypeStringList:
			var phrases []string
			if err := json.Unmarshal(raw, &phrases); err != nil {
				return nil, fmt.Errorf("%s must be a list of strings, got %s", key, raw)
			}
			for _, phrase := range phrases {
				if strings.Contains(phrase, ",") {
					return nil, fmt.Errorf("%s: %q holds a comma, which the stored list uses to separate phrases", key, phrase)
				}
			}
			changes[key] = strings.Join(phrases, ",")
		default:
			var value string
			if err := json.Unmarshal(raw, &value); err != nil {
				return nil, fmt.Errorf("%s must be a string, got %s", key, raw)
			}
			changes[key] = value
		}
	}
	return changes, nil
}

// DispatchSettings is what one dispatch decision reads, taken from the
// registry at the moment of use.
type DispatchSettings struct {
	PoolSize             int
	ContinuationWindow   time.Duration
	DefaultEffort        string
	RaisedEffort         string
	DefaultModel         string
	EffortRaisingPhrases []string
	// AddresseeCheckModelRole is the model-store role the addressee check asks.
	AddresseeCheckModelRole string
	// MaximumQuickSegments is how many segments one quick recording may
	// send; zero is no limit.
	MaximumQuickSegments int
	InstanceID           string
	WorkingDirectory     string
	RaisedInstanceID     string
	RaisedModel          string
	// DefaultServiceTier is the provider's speed tier of a session at the
	// defaults; empty leaves the provider's own.
	DefaultServiceTier string
	UltraInstanceID    string
	UltraModel         string
	UltraEffort        string
	UltraServiceTier   string
	// PrepareWaitingSessions sends each pooled session preparationMessage
	// before it counts as ready.
	PrepareWaitingSessions bool
}

// StreamSettings is what a streamed recording's detector reads, taken when
// the utterance is made.
type StreamSettings struct {
	EndpointSilence    time.Duration
	EagerSilence       time.Duration
	NoSpeechTimeout    time.Duration
	MaximumRecording   time.Duration
	ContinuationWindow time.Duration
	Transcriber        string
	// MaximumQuickSegments is how many segments a quick recording may hold
	// before it is told to stop; zero is no limit.
	MaximumQuickSegments int
	// HighPassCutoffHertz filters the audio before the detector and the
	// transcriber; zero leaves it as it is.
	HighPassCutoffHertz int
	// MinimumSegmentMeanSpeechProbability drops a segment the detector
	// barely heard as speech; zero drops none.
	MinimumSegmentMeanSpeechProbability float64
	// TurnCompleteThreshold, TurnCheckSilence and MaximumTurnSilence are
	// when the turn detector is asked and what its word is worth.
	TurnCompleteThreshold float64
	TurnCheckSilence      time.Duration
	MaximumTurnSilence    time.Duration
	// PartialTranscriptInterval is how often the words so far are shown;
	// zero is never.
	PartialTranscriptInterval time.Duration
	// BackupTranscriber gets the speech too when Transcriber is late or
	// fails; empty is none.
	BackupTranscriber      string
	BackupTranscriberDelay time.Duration
}

// StreamSettingsFrom reads StreamSettings from the registry.
func StreamSettingsFrom(registry *servicesettings.Registry) StreamSettings {
	milliseconds := func(key string) time.Duration { return time.Duration(registry.Integer(key)) * time.Millisecond }
	return StreamSettings{
		EndpointSilence:                     milliseconds(SettingEndpointSilenceMilliseconds),
		EagerSilence:                        milliseconds(SettingEagerSilenceMilliseconds),
		NoSpeechTimeout:                     milliseconds(SettingNoSpeechTimeoutMilliseconds),
		MaximumRecording:                    milliseconds(SettingMaximumRecordingMilliseconds),
		ContinuationWindow:                  milliseconds(SettingContinuationWindowMilliseconds),
		Transcriber:                         registry.String(SettingTranscriber),
		MaximumQuickSegments:                registry.Integer(SettingMaximumQuickSegments),
		HighPassCutoffHertz:                 registry.Integer(SettingHighPassCutoffHertz),
		MinimumSegmentMeanSpeechProbability: registry.Decimal(SettingMinimumSegmentMeanSpeechProbability),
		TurnCompleteThreshold:               registry.Decimal(SettingTurnCompleteThreshold),
		TurnCheckSilence:                    milliseconds(SettingTurnCheckSilenceMilliseconds),
		MaximumTurnSilence:                  milliseconds(SettingMaximumTurnSilenceMilliseconds),
		PartialTranscriptInterval:           milliseconds(SettingPartialTranscriptIntervalMs),
		BackupTranscriber:                   registry.String(SettingBackupTranscriber),
		BackupTranscriberDelay:              milliseconds(SettingBackupTranscriberDelayMilliseconds),
	}
}

// DispatchSettingsFrom reads DispatchSettings from the registry.
func DispatchSettingsFrom(registry *servicesettings.Registry) DispatchSettings {
	return DispatchSettings{
		PoolSize:                registry.Integer(SettingPoolSize),
		ContinuationWindow:      time.Duration(registry.Integer(SettingContinuationWindowMilliseconds)) * time.Millisecond,
		DefaultEffort:           registry.String(SettingDefaultEffort),
		RaisedEffort:            registry.String(SettingRaisedEffort),
		DefaultModel:            registry.String(SettingDefaultModel),
		EffortRaisingPhrases:    registry.StringList(SettingEffortRaisingPhrases),
		AddresseeCheckModelRole: registry.ModelRole(SettingAddresseeCheckModelRole),
		MaximumQuickSegments:    registry.Integer(SettingMaximumQuickSegments),
		InstanceID:              registry.String(SettingInstanceID),
		WorkingDirectory:        registry.String(SettingSessionWorkingDirectory),
		RaisedInstanceID:        registry.String(SettingRaisedInstanceID),
		RaisedModel:             registry.String(SettingRaisedModel),
		DefaultServiceTier:      registry.String(SettingDefaultServiceTier),
		UltraInstanceID:         registry.String(SettingUltraInstanceID),
		UltraModel:              registry.String(SettingUltraModel),
		UltraEffort:             registry.String(SettingUltraEffort),
		UltraServiceTier:        registry.String(SettingUltraServiceTier),
		PrepareWaitingSessions:  registry.Boolean(SettingPrepareWaitingSessions),
	}
}

// RegisterSettingsHandler serves the registry at GET /settings, the shape
// every service on the host answers. Changes go through PATCH
// /api/voice/settings, which names the person making them.
func RegisterSettingsHandler(mux *http.ServeMux, registry *servicesettings.Registry) {
	mux.Handle("GET /settings", servicesettings.Handler(registry, "/settings"))
}
