package voiceintake

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"
)

// SpeechTranscriber turns a segment's audio into text.
type SpeechTranscriber interface {
	// Transcribe returns the transcript exactly as the transcription service
	// gave it, with word times when the service gives them. An empty
	// transcript is not an error.
	Transcribe(ctx context.Context, wav []byte) (Transcript, error)
}

// Transcript is a transcription service's answer.
type Transcript struct {
	Text string
	// Words is empty when the service gives no word times (whisper-server's
	// json answer has none; speech-server's has them).
	Words []TranscriptWord
	// TranscribedBy names the service that answered, when more than one was
	// asked; empty when only one was.
	TranscribedBy string
}

// TranscriptWord is one word and where it lies in the audio sent.
type TranscriptWord struct {
	Word    string `json:"word"`
	StartMs int64  `json:"start_ms"`
	EndMs   int64  `json:"end_ms"`
}

// Transcribers are the transcription services by name, as
// VOICE_INTAKE_TRANSCRIBERS lists them.
type Transcribers map[string]SpeechTranscriber

// Named returns the transcriber called name, or an error naming the ones
// there are.
func (transcribers Transcribers) Named(name string) (SpeechTranscriber, error) {
	if transcriber, ok := transcribers[name]; ok && name != "" {
		return transcriber, nil
	}
	names := make([]string, 0, len(transcribers))
	for known := range transcribers {
		names = append(names, known)
	}
	sort.Strings(names)
	return nil, fmt.Errorf("no transcriber is named %q; %s (VOICE_INTAKE_TRANSCRIBERS) names: %s", name, SettingTranscribers, strings.Join(names, ", "))
}

// transcriberWithBackup asks one service and, when it has failed or is
// slower than delay, a second one as well; the first answer is used. A
// graphics card in another building can be off, and a person who has just
// spoken must not wait to find out.
type transcriberWithBackup struct {
	first, backup         SpeechTranscriber
	firstName, backupName string
	delay                 time.Duration
}

// WithBackup returns the transcriber called name backed by the one called
// backupName, or by itself when backupName is empty or the same.
func (transcribers Transcribers) WithBackup(name, backupName string, delay time.Duration) (SpeechTranscriber, error) {
	first, err := transcribers.Named(name)
	if err != nil || backupName == "" || backupName == name {
		return first, err
	}
	backup, err := transcribers.Named(backupName)
	if err != nil {
		return nil, err
	}
	return &transcriberWithBackup{first: first, backup: backup, firstName: name, backupName: backupName, delay: delay}, nil
}

// withoutBackup is the first service of a transcriber with a backup, or the
// transcriber itself.
func withoutBackup(transcriber SpeechTranscriber) SpeechTranscriber {
	if withBackup, ok := transcriber.(*transcriberWithBackup); ok {
		return withBackup.first
	}
	return transcriber
}

// Transcribe answers with whichever service answers first. It fails only
// when both have.
func (t *transcriberWithBackup) Transcribe(ctx context.Context, wav []byte) (Transcript, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type answer struct {
		transcript Transcript
		err        error
	}
	answers := make(chan answer, 2)
	ask := func(name string, transcriber SpeechTranscriber) {
		transcript, err := transcriber.Transcribe(ctx, wav)
		if err != nil {
			err = fmt.Errorf("%s: %w", name, err)
		}
		transcript.TranscribedBy = name
		answers <- answer{transcript, err}
	}
	go ask(t.firstName, t.first)
	late := time.NewTimer(t.delay)
	defer late.Stop()
	waiting, backupAsked := 1, false
	askBackup := func(why string) {
		backupAsked = true
		waiting++
		go ask(t.backupName, t.backup)
		// Logged after: on a busy disk the write itself can take longer
		// than the backup does.
		log.Printf("[transcribe] %s %s, so %s is asked too", t.firstName, why, t.backupName)
	}
	var failures []error
	for waiting > 0 {
		select {
		case given := <-answers:
			waiting--
			if given.err == nil {
				return given.transcript, nil
			}
			failures = append(failures, given.err)
			if !backupAsked {
				askBackup("failed (" + given.err.Error() + ")")
			}
		case <-late.C:
			if !backupAsked {
				askBackup(fmt.Sprintf("has not answered in %s", t.delay))
			}
		}
	}
	return Transcript{}, errors.Join(failures...)
}

// WhisperServerTranscriber calls a whisper.cpp whisper-server's inference
// route, or speech-server's, which takes the same form: multipart field
// "file", JSON answer {"text": …} and from speech-server also "words".
type WhisperServerTranscriber struct {
	inferenceURL string
	client       *http.Client
}

// NewWhisperServerTranscriber builds a transcriber for the inference route at
// inferenceURL, for example http://127.0.0.1:<port>/inference.
func NewWhisperServerTranscriber(inferenceURL string) *WhisperServerTranscriber {
	return &WhisperServerTranscriber{inferenceURL: inferenceURL, client: &http.Client{}}
}

// Transcribe sends the WAV at temperature 0. The audio context is left at
// whisper's full 30 seconds: a context sized to a short clip was three times
// faster when measured but repeated sentences and turned silence into words.
func (t *WhisperServerTranscriber) Transcribe(ctx context.Context, wav []byte) (Transcript, error) {
	text, words, err := t.transcribe(ctx, wav)
	return Transcript{Text: text, Words: words}, err
}

func (t *WhisperServerTranscriber) transcribe(ctx context.Context, wav []byte) (string, []TranscriptWord, error) {
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	file, err := form.CreateFormFile("file", "segment.wav")
	if err != nil {
		return "", nil, err
	}
	if _, err := file.Write(wav); err != nil {
		return "", nil, err
	}
	for field, value := range map[string]string{"response_format": "json", "temperature": "0"} {
		if err := form.WriteField(field, value); err != nil {
			return "", nil, err
		}
	}
	if err := form.Close(); err != nil {
		return "", nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, t.inferenceURL, &body)
	if err != nil {
		return "", nil, err
	}
	request.Header.Set("Content-Type", form.FormDataContentType())
	response, err := t.client.Do(request)
	if err != nil {
		return "", nil, fmt.Errorf("transcription service: %w", err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return "", nil, fmt.Errorf("transcription service: read answer: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		return "", nil, fmt.Errorf("transcription service answered %d: %s", response.StatusCode, strings.TrimSpace(string(raw)))
	}
	var answer struct {
		Text  *string          `json:"text"`
		Words []TranscriptWord `json:"words"`
		Error string           `json:"error"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil {
		return "", nil, fmt.Errorf("transcription service: answer is not JSON: %v", err)
	}
	if answer.Error != "" {
		return "", nil, fmt.Errorf("transcription service: %s", answer.Error)
	}
	if answer.Text == nil {
		return "", nil, errors.New("transcription service: answer has no text field")
	}
	return *answer.Text, answer.Words, nil
}

// nonSpeechMarker matches a transcript that is only a marker whisper writes
// for audio without words, such as "[BLANK_AUDIO]" or "(silence)".
var nonSpeechMarker = regexp.MustCompile(`^(\[[^\]]*\]|\([^)]*\))$`)

// spokenText is the words of a raw transcript: whitespace, including the line
// breaks whisper puts between its own segments, becomes single spaces, and a
// transcript that is only a non-speech marker is empty.
func spokenText(rawTranscript string) string {
	text := strings.Join(strings.Fields(rawTranscript), " ")
	if nonSpeechMarker.MatchString(text) {
		return ""
	}
	return text
}

// segmentAudioSampleRate etc. are the one format the segment audio route takes:
// what the phone records, and what whisper-server reads without converting.
const (
	segmentAudioSampleRate    = 16000
	segmentAudioChannels      = 1
	segmentAudioBitsPerSample = 16
)

// wavDurationMs checks that wav is a 16 kHz mono 16-bit PCM WAV file and
// returns the length of its audio.
func wavDurationMs(wav []byte) (int64, error) {
	if len(wav) < 12 || string(wav[0:4]) != "RIFF" || string(wav[8:12]) != "WAVE" {
		return 0, errors.New("the body is not a WAV file: it does not start with RIFF…WAVE")
	}
	var haveFormat bool
	offset := 12
	for offset+8 <= len(wav) {
		chunkID := string(wav[offset : offset+4])
		chunkSize := int(binary.LittleEndian.Uint32(wav[offset+4 : offset+8]))
		chunkStart := offset + 8
		switch chunkID {
		case "fmt ":
			if chunkSize < 16 || chunkStart+16 > len(wav) {
				return 0, errors.New("the WAV fmt chunk is too short")
			}
			audioFormat := binary.LittleEndian.Uint16(wav[chunkStart:])
			channels := binary.LittleEndian.Uint16(wav[chunkStart+2:])
			sampleRate := binary.LittleEndian.Uint32(wav[chunkStart+4:])
			bitsPerSample := binary.LittleEndian.Uint16(wav[chunkStart+14:])
			if audioFormat != 1 || channels != segmentAudioChannels || sampleRate != segmentAudioSampleRate || bitsPerSample != segmentAudioBitsPerSample {
				return 0, fmt.Errorf("the WAV is format %d, %d channels, %d Hz, %d bits; this route takes PCM (1), %d channel, %d Hz, %d bits",
					audioFormat, channels, sampleRate, bitsPerSample, segmentAudioChannels, segmentAudioSampleRate, segmentAudioBitsPerSample)
			}
			haveFormat = true
		case "data":
			if !haveFormat {
				return 0, errors.New("the WAV data chunk comes before its fmt chunk")
			}
			// A recorder that streams may leave the size unset or too large;
			// count what is actually there.
			dataBytes := len(wav) - chunkStart
			if chunkSize < dataBytes {
				dataBytes = chunkSize
			}
			bytesPerSecond := segmentAudioSampleRate * segmentAudioChannels * segmentAudioBitsPerSample / 8
			return int64(dataBytes) * 1000 / int64(bytesPerSecond), nil
		}
		offset = chunkStart + chunkSize + chunkSize%2
	}
	return 0, errors.New("the WAV has no data chunk")
}
