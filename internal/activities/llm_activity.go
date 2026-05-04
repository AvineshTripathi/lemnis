// Package activities contains all Temporal Activities for the Lemnis.
//
// KEY INVARIANT: Every Activity MUST check the action cache first.
// During Temporal's deterministic replay, we short-circuit the real
// external call and return the cached result. This gives us zero LLM
// calls and zero tool executions on replay — the core of time-travel.
package activities

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/sashabaranov/go-openai"
	"go.temporal.io/sdk/activity"

	"github.com/AvineshTripathi/lemnis/internal/workflow"
	"github.com/AvineshTripathi/lemnis/pkg/types"
)

// maxParseRetries is the number of times we re-prompt the LLM if it returns
// a malformed response (e.g. missing required payload fields). This is the
// LLM-level retry, not Temporal's activity-level retry.
const maxParseRetries = 3

// requiredPayloadFields maps each ActionType to the payload keys it needs.
// validateIntent uses this to catch malformed LLM output before it reaches
// the ActionActivity — the source of the original "missing 'code'" error.
var requiredPayloadFields = map[types.ActionType][]string{
	types.ActionCodeExec:    {"code"},
	types.ActionFileWrite:   {"path", "content"},
	types.ActionAPICall:     {"url"},
	types.ActionWebSearch:   {"query"},
	types.ActionGitCommit:   {},
	types.ActionGitCheckout: {"ref"},
}

// LLMActivities holds dependencies for the LLM activity.
type LLMActivities struct {
	openaiClient *openai.Client
	store        types.CheckpointStore
	model        string
}

// NewLLMActivities creates a new LLMActivities instance.
func NewLLMActivities(apiKey, baseURL, model string, store types.CheckpointStore) *LLMActivities {
	config := openai.DefaultConfig(apiKey)
	if baseURL != "" {
		// Set a custom BaseURL if provided. For Ollama: "http://localhost:11434/v1"
		config.BaseURL = baseURL
	}
	return &LLMActivities{
		openaiClient: openai.NewClientWithConfig(config),
		store:        store,
		model:        model,
	}
}

// LLMActivity is the THINK step: calls the LLM to produce the next Thought + Intent.
//
// Replay behaviour: during Temporal replay the activity returns a cached result
// from the action_cache table — no external API call is made. This is how
// "zero LLM calls on replay" is achieved.
//
// Retry behaviour: if the LLM returns a syntactically valid but semantically
// malformed response (e.g. missing required payload fields), we re-prompt up to
// maxParseRetries times, feeding the exact validation error back to the LLM so
// it can self-correct. Only after exhausting retries do we return an error to
// Temporal, which will then apply its own activity-level retry policy.
func (a *LLMActivities) LLMActivity(ctx context.Context, input workflow.LLMActivityInput) (*workflow.LLMActivityOutput, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("LLMActivity called", "workflow_id", input.WorkflowID, "event_id", input.EventID)

	// ── Replay cache check ───────────────────────────────────────────────────
	// If we've already computed this step (identified by workflow_id + event_id),
	// return the stored result immediately — zero LLM calls, zero cost.
	if cached, ok := a.store.GetCachedAction(input.WorkflowID, input.EventID); ok {
		logger.Info("LLMActivity: returning cached result (replay mode)", "event_id", input.EventID)
		var out workflow.LLMActivityOutput
		if err := json.Unmarshal([]byte(cached.Output), &out); err == nil {
			return &out, nil
		}
	}

	// ── Build the initial message history ────────────────────────────────────
	messages := buildMessages(input)

	// ── LLM call with parse-level retry loop ─────────────────────────────────
	// We distinguish two kinds of failures:
	//   (a) API error        → hard failure, bubble up to Temporal for retry
	//   (b) Bad LLM output   → soft failure, re-prompt the same LLM with the error
	var out *workflow.LLMActivityOutput
	var lastParseErr error

	for attempt := 0; attempt < maxParseRetries; attempt++ {
		if attempt > 0 {
			// Feed the validation error back to the LLM as a user message so it
			// can self-correct. This avoids burning a full Temporal retry.
			logger.Info("LLMActivity: re-prompting after bad output",
				"attempt", attempt, "reason", lastParseErr.Error())
			messages = appendCorrectionMsg(messages, lastParseErr)
		}

		activity.RecordHeartbeat(ctx, fmt.Sprintf("calling LLM (attempt %d)", attempt+1))

		rawContent, err := a.callLLM(ctx, messages)
		if err != nil {
			// Hard API failure — do not retry at the prompt level, let Temporal handle it.
			return nil, fmt.Errorf("LLM API call failed: %w", err)
		}

		logger.Info("LLMActivity: raw response", "attempt", attempt+1, "content", rawContent)

		out = parseAgentResponse(rawContent, input.WorkflowID, input.EventID)

		// Validate the parsed output before accepting it
		if validErr := validateOutput(out); validErr != nil {
			lastParseErr = validErr
			continue // re-prompt the LLM
		}

		lastParseErr = nil
		break
	}

	if lastParseErr != nil {
		return nil, fmt.Errorf("LLM produced invalid output after %d attempts: %w", maxParseRetries, lastParseErr)
	}

	// ── Cache the result for deterministic replay ─────────────────────────────
	outJSON, _ := json.Marshal(out)
	_ = a.store.CacheAction(input.WorkflowID, input.EventID, types.ActionResult{
		IntentID:  uuid.NewString(),
		EventID:   input.EventID,
		Output:    string(outJSON),
		Timestamp: time.Now(),
	})

	return out, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// Internal helpers
// ─────────────────────────────────────────────────────────────────────────────

// callLLM sends the message list to the LLM and returns the raw text content.
func (a *LLMActivities) callLLM(ctx context.Context, messages []openai.ChatCompletionMessage) (string, error) {
	resp, err := a.openaiClient.CreateChatCompletion(ctx, openai.ChatCompletionRequest{
		Model:       a.model,
		Messages:    messages,
		Temperature: 0.2, // Lower = more deterministic/structured output. Critical for local models.
		Stop:        []string{"OBSERVATION:"},
	})
	if err != nil {
		return "", err
	}
	if len(resp.Choices) == 0 {
		return "", fmt.Errorf("LLM returned no choices")
	}
	return strings.TrimSpace(resp.Choices[0].Message.Content), nil
}

// buildMessages assembles the full prompt history for a THINK step.
func buildMessages(input workflow.LLMActivityInput) []openai.ChatCompletionMessage {
	msgs := []openai.ChatCompletionMessage{
		{Role: openai.ChatMessageRoleSystem, Content: buildSystemPrompt(input.Task)},
	}

	// Replay conversation history as alternating assistant/user messages
	for _, step := range input.ConversationHistory {
		role := openai.ChatMessageRoleAssistant
		if step.StepType == types.StepObserve || step.StepType == types.StepHITL {
			role = openai.ChatMessageRoleUser
		}
		msgs = append(msgs, openai.ChatCompletionMessage{
			Role:    role,
			Content: step.Content,
		})
	}

	// HITL override — injected as a high-priority user message
	if input.Correction != nil {
		msgs = append(msgs, openai.ChatCompletionMessage{
			Role: openai.ChatMessageRoleUser,
			Content: fmt.Sprintf(
				"[HUMAN OVERRIDE] Operator '%s' corrected your last action.\nReason: %s\nCorrected step: %s\n\nPlease continue from here.",
				input.Correction.Operator,
				input.Correction.Reason,
				input.Correction.CorrectedStep,
			),
		})
	}

	return msgs
}

// appendCorrectionMsg adds a user message telling the LLM exactly what was
// wrong with its last response, prompting it to fix the format.
func appendCorrectionMsg(msgs []openai.ChatCompletionMessage, err error) []openai.ChatCompletionMessage {
	return append(msgs, openai.ChatCompletionMessage{
		Role: openai.ChatMessageRoleUser,
		Content: fmt.Sprintf(
			"Your last response was rejected because: %s\n\n"+
				"You MUST fix your response and follow the exact format shown in the system prompt. "+
				"Every ACTION must include ALL required payload fields for that action_type. Try again.",
			err.Error(),
		),
	})
}

// buildSystemPrompt constructs the strict ReAct prompt with exhaustive examples.
// It's intentionally verbose because smaller local models (like llama3.2) need
// explicit, pattern-matchable examples to produce well-formed structured output.
func buildSystemPrompt(task string) string {
	return fmt.Sprintf(`You are a precise autonomous agent. Your ONLY job is to complete the following task:

TASK: %s

═══════════════════════════════════════════════════
OUTPUT FORMAT — READ THIS CAREFULLY
═══════════════════════════════════════════════════

Every response MUST be EXACTLY one of these two formats. No extra text. No markdown. No explanations.

FORMAT 1 — To take an action:
THOUGHT: <one sentence of reasoning>
ACTION: <a single valid JSON object>

FORMAT 2 — When the task is fully complete:
FINAL_ANSWER: <the final result>

═══════════════════════════════════════════════════
ACTION JSON SCHEMA — COPY THESE EXACTLY
═══════════════════════════════════════════════════

Run a shell command or code:
ACTION: {"action_type": "code_exec", "payload": {"code": "echo hello world", "language": "bash"}}

Write content to a file:
ACTION: {"action_type": "file_write", "payload": {"path": "relative/path/to/file.txt", "content": "file content here"}}

Make an HTTP request:
ACTION: {"action_type": "api_call", "payload": {"url": "https://example.com/api", "method": "GET"}}

Search the web:
ACTION: {"action_type": "web_search", "payload": {"query": "your search query"}}

Commit the current state to git:
ACTION: {"action_type": "git_commit", "payload": {"message": "describe what was done"}}

═══════════════════════════════════════════════════
STRICT RULES — NEVER VIOLATE THESE
═══════════════════════════════════════════════════

1. The ACTION line must be a single, complete, valid JSON object on ONE line.
2. Every action_type has REQUIRED fields in "payload". You MUST include them ALL:
   - code_exec   → MUST have "code" (string) and "language" (string, e.g. "bash")
   - file_write  → MUST have "path" (string) and "content" (string)
   - api_call    → MUST have "url" (string)
   - web_search  → MUST have "query" (string)
   - git_commit  → MUST have "message" (string). Use "work_dir" (string) if working in a subdirectory.
3. Do NOT include any text before THOUGHT: or after the ACTION JSON.
4. Do NOT wrap the JSON in markdown code fences.
5. Use FINAL_ANSWER only when the task is completely finished.

═══════════════════════════════════════════════════
FULL EXAMPLE — FOLLOW THIS PATTERN
═══════════════════════════════════════════════════

Turn 1:
THOUGHT: I need to write a Python script to print hello world.
ACTION: {"action_type": "file_write", "payload": {"path": "hello.py", "content": "print('hello world')"}}

Turn 2 (after the file was written):
THOUGHT: The file was created. Now I need to run it to verify it works.
ACTION: {"action_type": "code_exec", "payload": {"code": "python3 hello.py", "language": "bash"}}

Turn 3 (after seeing "hello world" in the observation):
FINAL_ANSWER: The script hello.py was created and executed successfully, printing "hello world".`, task)
}

// validateOutput checks that the LLM's parsed response is semantically valid.
// Returns a descriptive error that gets fed back to the LLM on the next attempt.
func validateOutput(out *workflow.LLMActivityOutput) error {
	if out == nil {
		return fmt.Errorf("response was empty or could not be parsed at all")
	}

	// A FINAL_ANSWER response is always valid (no payload to check)
	if out.FinalAnswer != "" {
		return nil
	}

	// If the LLM output had neither a FINAL_ANSWER nor a parseable Intent,
	// it completely failed to follow the format
	if out.Intent == nil {
		return fmt.Errorf(
			"response did not contain a FINAL_ANSWER or a valid ACTION JSON line. " +
				"You must start your response with 'THOUGHT: ' followed by 'ACTION: {json}'",
		)
	}

	intent := out.Intent

	// Check the action type is one we know about
	required, known := requiredPayloadFields[intent.ActionType]
	if !known {
		return fmt.Errorf(
			"unknown action_type %q — valid types are: code_exec, file_write, api_call, web_search, git_commit, git_checkout",
			intent.ActionType,
		)
	}

	// Check every required payload field is present and non-empty
	if intent.Payload == nil && len(required) > 0 {
		return fmt.Errorf(
			"action_type %q requires a payload with fields %v but payload was empty or missing",
			intent.ActionType, required,
		)
	}

	for _, field := range required {
		val, exists := intent.Payload[field]
		if !exists {
			return fmt.Errorf(
				"action_type %q is missing required payload field %q. "+
					"Your ACTION JSON must look like: {\"action_type\":\"%s\",\"payload\":{\"%s\":\"...\",...}}",
				intent.ActionType, field, intent.ActionType, field,
			)
		}
		// Check that the value is non-empty (catches {"code": ""})
		if s, ok := val.(string); ok && strings.TrimSpace(s) == "" {
			return fmt.Errorf(
				"action_type %q has an empty value for required payload field %q — the value must not be blank",
				intent.ActionType, field,
			)
		}
	}

	return nil
}

// parseAgentResponse parses the raw LLM text into a structured LLMActivityOutput.
// Handles THOUGHT/ACTION format and FINAL_ANSWER format.
// Multi-line ACTION JSON is also supported (LLMs sometimes split it across lines).
func parseAgentResponse(raw, workflowID string, eventID int64) *workflow.LLMActivityOutput {
	out := &workflow.LLMActivityOutput{}

	lines := strings.Split(raw, "\n")
	var thoughtLines []string
	var actionLines []string
	inAction := false

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)

		switch {
		case strings.HasPrefix(trimmed, "FINAL_ANSWER:"):
			out.FinalAnswer = strings.TrimSpace(strings.TrimPrefix(trimmed, "FINAL_ANSWER:"))
			return out

		case strings.HasPrefix(trimmed, "THOUGHT:"):
			inAction = false
			thoughtLines = append(thoughtLines, strings.TrimPrefix(trimmed, "THOUGHT:"))

		case strings.HasPrefix(trimmed, "ACTION:"):
			inAction = true
			actionLines = append(actionLines, strings.TrimSpace(strings.TrimPrefix(trimmed, "ACTION:")))

		case inAction && (strings.HasPrefix(trimmed, "{") || strings.HasSuffix(trimmed, "}") || strings.Contains(trimmed, ":")):
			// Collect continuation lines of a multi-line JSON block
			actionLines = append(actionLines, trimmed)

		default:
			// Non-matching lines stop the action block collection
			if inAction && trimmed != "" {
				inAction = false
			}
		}
	}

	out.Thought = strings.TrimSpace(strings.Join(thoughtLines, " "))

	// Try to parse the collected action lines as JSON
	if len(actionLines) > 0 {
		actionJSON := strings.Join(actionLines, " ")
		// Strip markdown code fences if the model wrapped it anyway
		actionJSON = strings.TrimPrefix(actionJSON, "```json")
		actionJSON = strings.TrimPrefix(actionJSON, "```")
		actionJSON = strings.TrimSuffix(actionJSON, "```")
		actionJSON = strings.TrimSpace(actionJSON)

		var payload struct {
			ActionType types.ActionType `json:"action_type"`
			Payload    map[string]any   `json:"payload"`
		}
		if err := json.Unmarshal([]byte(actionJSON), &payload); err == nil {
			out.Intent = &types.Intent{
				ID:         uuid.NewString(),
				WorkflowID: workflowID,
				EventID:    eventID,
				ActionType: payload.ActionType,
				Payload:    payload.Payload,
				Timestamp:  time.Now(),
			}
		}
	}

	return out
}
