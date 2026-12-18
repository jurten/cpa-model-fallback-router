package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func executeStream(raw []byte) ([]byte, error) {
	var req rpcExecutorRequest
	if errUnmarshal := json.Unmarshal(raw, &req); errUnmarshal != nil {
		return nil, errUnmarshal
	}
	streamID := strings.TrimSpace(req.StreamID)
	if streamID == "" {
		return errorEnvelope("executor_error", "stream_id is required for executor.execute_stream"), nil
	}
	type startup struct {
		model string
		err   error
	}
	ready := make(chan startup, 1)
	go func() {
		started := false
		var errRun error
		defer func() {
			if recovered := recover(); recovered != nil {
				errRun = fmt.Errorf("stream orchestration panic: %v", recovered)
			}
			if !started {
				ready <- startup{err: errRun}
				return
			}
			if errRun != nil {
				closePluginStream(streamID, errRun.Error())
			} else {
				closePluginStream(streamID, "")
			}
		}()
		errRun = runExecutionFallbackStream(req.ExecutorRequest, req.HostCallbackID, streamID, func(model string) {
			started = true
			ready <- startup{model: model}
		})
	}()
	first := <-ready
	if first.err != nil {
		return errorEnvelopeWithStatus("executor_error", first.err.Error(), statusOrDefault(statusFromError(first.err))), nil
	}
	return okEnvelope(map[string]any{
		"headers": http.Header{"Content-Type": {"text/event-stream"}, selectedModelHeader: {first.model}},
	})
}

func runExecutionFallbackStream(exec pluginapi.ExecutorRequest, hostCallbackID, pluginStreamID string, onStart func(string)) error {
	cfg := loadedConfig()
	reqModel := strings.TrimSpace(exec.Model)
	rule, ok := matchingRule(cfg, executionSourceFormat(exec), reqModel)
	if !ok {
		return statusError{status: http.StatusBadGateway, message: "no fallback rule matched executor stream request"}
	}
	policy := fallbackPolicy(cfg, rule)
	primary := resolveModelToken(rule.PrimaryModel, reqModel)
	cooldownKey := fallbackCooldownKey(executionSourceFormat(exec), rule, primary)
	_, primarySkipped := primaryCooldowns.active(cooldownKey)
	bodyInfo := requestBodyInfo(exec)
	plan := executionPlan(rule, reqModel, primarySkipped, bodyInfo.Body)
	attempts := plan.Attempts
	if len(attempts) == 0 {
		return statusError{status: http.StatusBadGateway, message: "fallback rule produced no stream model attempts"}
	}

	var lastErr error
	for index, model := range attempts {
		body := requestBodyForModel(bodyInfo.Body, model)
		body, _, _, errTransform := applyExecutionTransform(cfg, exec, rule, model, bodyInfo.EntryProtocol, body)
		if errTransform != nil {
			return errTransform
		}
		status, emitted, errForward := forwardHostModelStream(exec, hostCallbackID, model, bodyInfo.EntryProtocol, bodyInfo.ResponseProtocol, body, pluginStreamID, onStart)
		if errForward == nil && successStatus(responseStatus(status, nil)) {
			if !emitted {
				onStart(model)
			}
			return nil
		}
		if errForward == nil {
			errForward = statusError{status: status, message: fmt.Sprintf("host model %s stream returned status %d", model, status)}
		}
		lastErr = errForward
		fallbackAllowed := shouldFallback(responseStatus(status, errForward), errForward, policy)
		if fallbackAllowed && strings.EqualFold(model, plan.Primary) {
			primaryCooldowns.mark(cooldownKey, fallbackCooldownDuration(policy))
		}
		if emitted || index == len(attempts)-1 || !fallbackAllowed {
			return errForward
		}
	}
	if lastErr != nil {
		return lastErr
	}
	return statusError{status: http.StatusBadGateway, message: "fallback stream execution failed"}
}

func forwardHostModelStream(exec pluginapi.ExecutorRequest, hostCallbackID, model, entryProtocol, responseProtocol string, body []byte, pluginStreamID string, onStart func(string)) (int, bool, error) {
	resp, errStart := startHostModelStream(exec, hostCallbackID, model, entryProtocol, responseProtocol, body)
	if errStart != nil {
		return responseStatus(0, errStart), false, errStart
	}
	if resp.StatusCode >= 400 {
		_ = closeHostModelStream(resp.StreamID)
		return resp.StatusCode, false, statusError{status: resp.StatusCode, message: fmt.Sprintf("host model %s stream returned status %d", model, resp.StatusCode)}
	}
	if strings.TrimSpace(resp.StreamID) == "" {
		return 0, false, fmt.Errorf("host model stream: empty stream_id")
	}
	defer func() { _ = closeHostModelStream(resp.StreamID) }()

	emitted := false
	for {
		chunk, errRead := readHostModelStream(resp.StreamID)
		if errRead != nil {
			return responseStatus(0, errRead), emitted, errRead
		}
		if chunk.Error != "" {
			return responseStatus(0, fmt.Errorf("%s", chunk.Error)), emitted, statusError{status: statusFromError(fmt.Errorf("%s", chunk.Error)), message: chunk.Error}
		}
		if len(chunk.Payload) > 0 {
			if !emitted {
				onStart(model)
				emitted = true
			}
			if errEmit := emitPluginStreamChunk(pluginStreamID, chunk.Payload); errEmit != nil {
				return 0, true, errEmit
			}
		}
		if chunk.Done {
			return http.StatusOK, emitted, nil
		}
	}
}
