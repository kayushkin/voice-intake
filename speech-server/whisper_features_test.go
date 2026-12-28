package main

import (
	"encoding/json"
	"math"
	"os"
	"testing"
)

// The reference values are pipecat's _whisper_features.py on the same
// made-up audio, repeated to the length each case names.
func TestFeaturesMatchTheReference(t *testing.T) {
	pcm, err := os.ReadFile("testdata/made-up-audio.pcm")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("testdata/made-up-audio-features.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Samples int          `json:"samples"`
		Picks   [][3]float64 `json:"picks"`
		Mean    float64      `json:"mean"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) != 2 {
		t.Fatalf("%d reference cases, want 2", len(cases))
	}
	base := pcmToFloat(pcm)
	for _, reference := range cases {
		samples := make([]float32, reference.Samples)
		for index := range samples {
			samples[index] = base[index%len(base)]
		}
		features := whisperFeatures(samples)
		if len(features) != featureBands*featureFrames {
			t.Fatalf("%d samples: %d features", reference.Samples, len(features))
		}
		sum := 0.0
		for _, value := range features {
			sum += float64(value)
		}
		if mean := sum / float64(len(features)); math.Abs(mean-reference.Mean) > 1e-3 {
			t.Errorf("%d samples: mean %.6f, want %.6f", reference.Samples, mean, reference.Mean)
		}
		for _, pick := range reference.Picks {
			got := float64(features[int(pick[0])*featureFrames+int(pick[1])])
			if math.Abs(got-pick[2]) > 2e-3 {
				t.Errorf("%d samples: band %v frame %v = %.5f, want %.5f", reference.Samples, pick[0], pick[1], got, pick[2])
			}
		}
	}
}

func BenchmarkFeatures(b *testing.B) {
	samples := make([]float32, featureSamples)
	for index := range samples {
		samples[index] = float32(math.Sin(float64(index) / 10))
	}
	for b.Loop() {
		whisperFeatures(samples)
	}
}
