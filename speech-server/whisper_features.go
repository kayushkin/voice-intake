package main

import (
	"math"

	"gonum.org/v1/gonum/dsp/fourier"
)

// The features the turn detector reads: 80 log-mel bands over 8 seconds at
// 16 kHz, computed the way Hugging Face's WhisperFeatureExtractor does with
// do_normalize. Smart Turn's reference is pipecat's _whisper_features.py;
// whisper_features_test.go checks this against its output.
const (
	featureSampleRate = 16000
	featureSeconds    = 8
	featureSamples    = featureSampleRate * featureSeconds
	featureWindow     = 400
	featureHop        = 160
	featureBands      = 80
	featureFrames     = featureSamples / featureHop
	featureBins       = featureWindow/2 + 1
)

// melBand is one triangular filter: weights for bins firstBin and on.
type melBand struct {
	firstBin int
	weights  []float64
}

var (
	hannWindow = makeHannWindow()
	melBands   = makeMelBands()
)

func makeHannWindow() []float64 {
	window := make([]float64, featureWindow)
	for index := range window {
		window[index] = 0.5 - 0.5*math.Cos(2*math.Pi*float64(index)/featureWindow)
	}
	return window
}

// Slaney's mel scale: straight below 1000 Hz, logarithmic above.
var slaneyLogStep = 27 / math.Log(6.4)

func hertzToMel(hertz float64) float64 {
	if hertz >= 1000 {
		return 15 + math.Log(hertz/1000)*slaneyLogStep
	}
	return 3 * hertz / 200
}

func melToHertz(mel float64) float64 {
	if mel >= 15 {
		return 1000 * math.Exp((mel-15)/slaneyLogStep)
	}
	return 200 * mel / 3
}

func makeMelBands() []melBand {
	low, high := hertzToMel(0), hertzToMel(featureSampleRate/2)
	edges := make([]float64, featureBands+2)
	for index := range edges {
		edges[index] = melToHertz(low + (high-low)*float64(index)/float64(featureBands+1))
	}
	bands := make([]melBand, featureBands)
	for band := range bands {
		left, center, right := edges[band], edges[band+1], edges[band+2]
		area := 2 / (right - left)
		for bin := 0; bin < featureBins; bin++ {
			frequency := float64(bin) * featureSampleRate / 2 / (featureBins - 1)
			weight := math.Min((frequency-left)/(center-left), (right-frequency)/(right-center))
			if weight <= 0 {
				continue
			}
			if len(bands[band].weights) == 0 {
				bands[band].firstBin = bin
			}
			bands[band].weights = append(bands[band].weights, weight*area)
		}
	}
	return bands
}

// whisperFeatures returns featureBands rows of featureFrames values for the
// last 8 seconds of samples; shorter audio is padded with silence in front.
func whisperFeatures(samples []float32) []float32 {
	if len(samples) > featureSamples {
		samples = samples[len(samples)-featureSamples:]
	}
	lead := featureSamples - len(samples)
	var sum float64
	for _, sample := range samples {
		sum += float64(sample)
	}
	mean := sum / featureSamples
	variance := float64(lead) * mean * mean
	for _, sample := range samples {
		difference := float64(sample) - mean
		variance += difference * difference
	}
	scale := 1 / math.Sqrt(variance/featureSamples+1e-7)

	// Reflect half a window at each end, as a centered spectrogram does.
	const half = featureWindow / 2
	padded := make([]float64, featureSamples+featureWindow)
	silence := -mean * scale
	for index := 0; index < lead; index++ {
		padded[half+index] = silence
	}
	for index, sample := range samples {
		padded[half+lead+index] = (float64(sample) - mean) * scale
	}
	for index := 0; index < half; index++ {
		padded[index] = padded[featureWindow-index]
		padded[len(padded)-1-index] = padded[len(padded)-1-featureWindow+index]
	}

	transform := fourier.NewFFT(featureWindow)
	frame := make([]float64, featureWindow)
	spectrum := make([]complex128, featureBins)
	power := make([]float64, featureBins)
	logs := make([]float64, featureBands*featureFrames)
	loudest := math.Inf(-1)
	for frameIndex := 0; frameIndex < featureFrames; frameIndex++ {
		start := frameIndex * featureHop
		if frameIndex > 0 && start+featureWindow <= half+lead {
			// Every frame inside the silence put in front is the same: a
			// two-second question is mostly such frames.
			for band := range featureBands {
				logs[band*featureFrames+frameIndex] = logs[band*featureFrames]
			}
			continue
		}
		for index := range frame {
			frame[index] = padded[start+index] * hannWindow[index]
		}
		transform.Coefficients(spectrum, frame)
		for bin, value := range spectrum {
			power[bin] = real(value)*real(value) + imag(value)*imag(value)
		}
		for band, filter := range melBands {
			energy := 0.0
			for index, weight := range filter.weights {
				energy += weight * power[filter.firstBin+index]
			}
			value := math.Log10(math.Max(1e-10, energy))
			logs[band*featureFrames+frameIndex] = value
			loudest = math.Max(loudest, value)
		}
	}
	features := make([]float32, len(logs))
	for index, value := range logs {
		features[index] = float32((math.Max(value, loudest-8) + 4) / 4)
	}
	return features
}
