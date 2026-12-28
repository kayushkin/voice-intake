// Command voice-intake serves the voice API: phone transcripts in, agent
// sessions out.
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"path/filepath"
	"time"

	"github.com/kayushkin/llm-bridge/servicesettings"
	voiceintake "github.com/kayushkin/voice-intake"
)

func main() {
	registry, err := voiceintake.NewSettingsRegistry(servicesettings.ProcessEnvironment())
	if err != nil {
		log.Fatalf("voice-intake: %v", err)
	}
	if err := registry.CheckRequired(); err != nil {
		log.Fatalf("voice-intake: %v", err)
	}
	dataDirectory := registry.String(voiceintake.SettingDataDirectory)
	store, err := voiceintake.OpenStore(dataDirectory)
	if err != nil {
		log.Fatalf("voice-intake: %v", err)
	}
	defer store.Close()
	if err := registry.AttachStoredValues(store.Settings(), nil); err != nil {
		log.Fatalf("voice-intake: %v", err)
	}

	absorbedStores, err := voiceintake.AbsorbedStoreEndpointsFrom(registry)
	if err != nil {
		log.Fatalf("voice-intake: %v", err)
	}
	bridgeURL := registry.String(voiceintake.SettingLLMBridgeURL)
	serviceToken := registry.String(voiceintake.SettingLLMBridgeServiceToken)
	bridge := voiceintake.NewHTTPSessionBridge(bridgeURL, serviceToken)
	addresseeJudge := voiceintake.NewBridgeAddresseeJudge(bridgeURL, serviceToken)
	settings := func() voiceintake.DispatchSettings { return voiceintake.DispatchSettingsFrom(registry) }
	principals := voiceintake.NewPrincipalStoreVerifier(absorbedStores.PrincipalStoreURL, absorbedStores.ServiceToken, time.Now)
	pool := voiceintake.NewSessionPool(store, bridge, settings, principals, time.Now)
	pool.SetBriefings(registry.StringMap(voiceintake.SettingBriefingCommands))
	dispatcher := voiceintake.NewDispatcher(store, bridge, addresseeJudge, pool, settings, time.Now, filepath.Join(dataDirectory, "audio"))
	transcribers := voiceintake.Transcribers{}
	for name, inferenceURL := range registry.StringMap(voiceintake.SettingTranscribers) {
		transcribers[name] = voiceintake.NewWhisperServerTranscriber(inferenceURL)
	}
	var detector voiceintake.SpeechDetector
	if detectionURL := registry.String(voiceintake.SettingSpeechDetectionURL); detectionURL != "" {
		detector = voiceintake.NewSpeechServerDetector(detectionURL)
	} else {
		log.Printf("voice-intake: VOICE_INTAKE_SPEECH_DETECTION_URL is empty; streaming utterances will be refused with 503")
	}
	dispatcher.SetSpeechServices(detector, transcribers)
	if turnDetectionURL := registry.String(voiceintake.SettingTurnDetectionURL); turnDetectionURL != "" {
		dispatcher.SetTurnDetector(voiceintake.NewSpeechServerTurnDetector(turnDetectionURL))
	} else {
		log.Printf("voice-intake: VOICE_INTAKE_TURN_DETECTION_URL is empty; segments end by silence alone")
	}
	dispatcher.SetReplayRecordingDirectory(filepath.Join(dataDirectory, "replay-recordings"))
	server := voiceintake.NewServer(store, dispatcher, pool, registry, transcribers, principals, time.Now)
	server.SetAppReleaseDirectory(filepath.Join(dataDirectory, "app-releases"))
	server.SetAppReleasePublishToken(registry.String(voiceintake.SettingAppReleasePublishToken))

	modelStore := voiceintake.NewModelStoreChecks(absorbedStores)
	server.SetSettingValidator(voiceintake.SettingAddresseeCheckModelRole, modelStore.CheckRole)
	validateTranscriber := func(ctx context.Context, name string) error {
		_, err := transcribers.Named(name)
		return err
	}
	server.SetSettingValidator(voiceintake.SettingTranscriber, validateTranscriber)
	server.SetSettingValidator(voiceintake.SettingBackupTranscriber, validateTranscriber)
	validateInstance := func(ctx context.Context, instanceID string) error {
		exists, err := bridge.InstanceExists(ctx, instanceID)
		if err != nil {
			return fmt.Errorf("%w: llm-bridge-server: %v", servicesettings.ErrSettingOwnerUnavailable, err)
		}
		if !exists {
			return fmt.Errorf("llm-bridge-server has no instance %q", instanceID)
		}
		return nil
	}
	server.SetSettingValidator(voiceintake.SettingDefaultModel, modelStore.CheckModel)
	server.SetSettingValidator(voiceintake.SettingRaisedModel, modelStore.CheckModel)
	server.SetSettingValidator(voiceintake.SettingUltraModel, modelStore.CheckModel)
	server.SetSettingValidator(voiceintake.SettingUltraInstanceID, validateInstance)
	server.SetSettingValidator(voiceintake.SettingInstanceID, validateInstance)
	server.SetSettingValidator(voiceintake.SettingRaisedInstanceID, validateInstance)
	registry.OnChange(func(key string) {
		go pool.Resync(context.Background())
	})

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := pool.Restore(ctx); err != nil {
			log.Printf("[pool] ERROR restore: %v", err)
		}
		if seconds := registry.Integer(voiceintake.SettingPoolCheckInterval); seconds > 0 {
			pool.CheckRegularly(context.Background(), time.Duration(seconds)*time.Second)
		}
	}()

	address := registry.String(voiceintake.SettingListenAddress)
	log.Printf("voice-intake listening on %s, llm-bridge-server at %s, principal-store at %s, model-store at %s", address, bridgeURL, absorbedStores.PrincipalStoreURL, absorbedStores.ModelStoreURL)
	httpServer := &http.Server{Addr: address, Handler: server.Handler(), ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(httpServer.ListenAndServe())
}
