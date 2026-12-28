package main

import (
	"errors"
	"fmt"
	"sync"

	onnxruntime "github.com/yalue/onnxruntime_go"
)

// TurnDetector says how likely it is that a speaker who has gone quiet has
// finished their turn, from the sound of their last 8 seconds: a falling
// voice at the end of a question, not the hanging one of a pause for
// thought. The model is pipecat's Smart Turn v3 (BSD-2), 8 MB, on the CPU.
type TurnDetector struct {
	mutex   sync.Mutex
	session *onnxruntime.DynamicAdvancedSession
}

// LoadTurnDetector loads the ONNX model through the ONNX Runtime library at
// libraryPath.
func LoadTurnDetector(libraryPath, modelPath string, threads int) (*TurnDetector, error) {
	onnxruntime.SetSharedLibraryPath(libraryPath)
	if err := onnxruntime.InitializeEnvironment(); err != nil {
		return nil, fmt.Errorf("start ONNX Runtime from %s: %w", libraryPath, err)
	}
	options, err := onnxruntime.NewSessionOptions()
	if err != nil {
		return nil, err
	}
	defer options.Destroy()
	if err := errors.Join(options.SetIntraOpNumThreads(threads), options.SetInterOpNumThreads(1)); err != nil {
		return nil, err
	}
	inputs, outputs, err := onnxruntime.GetInputOutputInfo(modelPath)
	if err != nil {
		return nil, fmt.Errorf("read the turn model %s: %w", modelPath, err)
	}
	if len(inputs) != 1 || len(outputs) != 1 {
		return nil, fmt.Errorf("the turn model %s has %d inputs and %d outputs, not one of each", modelPath, len(inputs), len(outputs))
	}
	session, err := onnxruntime.NewDynamicAdvancedSession(modelPath, []string{inputs[0].Name}, []string{outputs[0].Name}, options)
	if err != nil {
		return nil, fmt.Errorf("load the turn model %s: %w", modelPath, err)
	}
	return &TurnDetector{session: session}, nil
}

// CompleteProbability is the probability, 0 to 1, that the turn ending with
// these 16 kHz samples is complete.
func (d *TurnDetector) CompleteProbability(samples []float32) (float64, error) {
	if len(samples) == 0 {
		return 0, errors.New("no audio")
	}
	input, err := onnxruntime.NewTensor(onnxruntime.NewShape(1, featureBands, featureFrames), whisperFeatures(samples))
	if err != nil {
		return 0, err
	}
	defer input.Destroy()
	d.mutex.Lock()
	defer d.mutex.Unlock()
	outputs := []onnxruntime.Value{nil}
	if err := d.session.Run([]onnxruntime.Value{input}, outputs); err != nil {
		return 0, fmt.Errorf("run the turn model: %w", err)
	}
	defer outputs[0].Destroy()
	probabilities, ok := outputs[0].(*onnxruntime.Tensor[float32])
	if !ok || len(probabilities.GetData()) != 1 {
		return 0, fmt.Errorf("the turn model answered %T, not one probability", outputs[0])
	}
	return float64(probabilities.GetData()[0]), nil
}
