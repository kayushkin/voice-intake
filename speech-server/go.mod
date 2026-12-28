module github.com/kayushkin/voice-intake/speech-server

go 1.25.9

require (
	github.com/kayushkin/llm-bridge v0.0.0
	github.com/yalue/onnxruntime_go v1.38.1
	gonum.org/v1/gonum v0.18.0
)

replace github.com/kayushkin/llm-bridge => ../../llm-bridge
