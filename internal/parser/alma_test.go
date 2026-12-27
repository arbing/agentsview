// ABOUTME: Tests for the Alma chat_threads.db parser: thread parsing,
// ABOUTME: subagent sessions, usage, fingerprints, and provider source methods.
package parser

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// almaTestDDL mirrors the subset of Alma's chat_threads.db schema that the
// parser requires, plus the optional workspace and trash tables. The synthetic
// values replace anything observed in a live database.
const almaTestDDL = `
CREATE TABLE chat_threads (
	id TEXT PRIMARY KEY,
	title TEXT NOT NULL,
	model TEXT,
	reasoning_effort TEXT,
	metadata TEXT DEFAULT '{}',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL,
	is_incognito INTEGER NOT NULL DEFAULT 0,
	workspace_id TEXT
);
CREATE TABLE chat_messages (
	id TEXT PRIMARY KEY,
	thread_id TEXT NOT NULL,
	message TEXT NOT NULL,
	timestamp TEXT NOT NULL,
	metadata TEXT DEFAULT '{}',
	parent_tool_call_id TEXT
);
CREATE TABLE usage_records (
	id TEXT PRIMARY KEY,
	message_id TEXT NOT NULL,
	thread_id TEXT NOT NULL,
	model TEXT,
	provider_id TEXT,
	input_tokens INTEGER DEFAULT 0,
	output_tokens INTEGER DEFAULT 0,
	cached_input_tokens INTEGER DEFAULT 0,
	cache_write_input_tokens INTEGER DEFAULT 0,
	reasoning_tokens INTEGER DEFAULT 0,
	timestamp TEXT NOT NULL
);
CREATE TABLE aux_usage_records (
	id TEXT PRIMARY KEY,
	purpose TEXT NOT NULL DEFAULT '',
	model TEXT,
	provider_id TEXT,
	thread_id TEXT,
	input_tokens INTEGER DEFAULT 0,
	output_tokens INTEGER DEFAULT 0,
	cached_input_tokens INTEGER DEFAULT 0,
	cache_write_input_tokens INTEGER DEFAULT 0,
	reasoning_tokens INTEGER DEFAULT 0,
	timestamp TEXT NOT NULL
);
CREATE TABLE workspaces (
	id TEXT PRIMARY KEY,
	path TEXT NOT NULL,
	worktree_branch TEXT
);
CREATE TABLE thread_trash (
	thread_id TEXT PRIMARY KEY
);
`

func newAlmaTestDB(t *testing.T) (string, *sql.DB) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), AlmaDBRelPath)
	conn, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.Exec(almaTestDDL)
	require.NoError(t, err)
	return dbPath, conn
}

type almaTestThread struct {
	id          string
	title       string
	model       string
	effort      string
	metadata    string
	createdAt   string
	updatedAt   string
	incognito   bool
	workspaceID string
}

func insertAlmaTestThread(t *testing.T, conn *sql.DB, th almaTestThread) {
	t.Helper()
	if th.metadata == "" {
		th.metadata = "{}"
	}
	var workspace any
	if th.workspaceID != "" {
		workspace = th.workspaceID
	}
	_, err := conn.Exec(`
		INSERT INTO chat_threads
			(id, title, model, reasoning_effort, metadata, created_at,
			 updated_at, is_incognito, workspace_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		th.id, th.title, th.model, th.effort, th.metadata, th.createdAt,
		th.updatedAt, th.incognito, workspace,
	)
	require.NoError(t, err)
}

func insertAlmaTestMessage(
	t *testing.T, conn *sql.DB, id, threadID, timestamp, metadata string,
	parentToolCallID string, message map[string]any,
) {
	t.Helper()
	if metadata == "" {
		metadata = "{}"
	}
	raw, err := json.Marshal(message)
	require.NoError(t, err)
	var parent any
	if parentToolCallID != "" {
		parent = parentToolCallID
	}
	_, err = conn.Exec(`
		INSERT INTO chat_messages
			(id, thread_id, message, timestamp, metadata, parent_tool_call_id)
		VALUES (?, ?, ?, ?, ?, ?)`,
		id, threadID, string(raw), timestamp, metadata, parent,
	)
	require.NoError(t, err)
}

func insertAlmaTestUsage(
	t *testing.T, conn *sql.DB,
	id, messageID, threadID, model, providerID string,
	input, output, cacheRead, cacheWrite, reasoning int,
	timestamp string,
) {
	t.Helper()
	_, err := conn.Exec(`
		INSERT INTO usage_records
			(id, message_id, thread_id, model, provider_id, input_tokens,
			 output_tokens, cached_input_tokens, cache_write_input_tokens,
			 reasoning_tokens, timestamp)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, messageID, threadID, model, providerID, input, output,
		cacheRead, cacheWrite, reasoning, timestamp,
	)
	require.NoError(t, err)
}

func insertAlmaTestAuxUsage(
	t *testing.T, conn *sql.DB,
	id, purpose, threadID, model string,
	input, output, cacheRead, cacheWrite, reasoning int,
	timestamp string,
) {
	t.Helper()
	_, err := conn.Exec(`
		INSERT INTO aux_usage_records
			(id, purpose, model, thread_id, input_tokens, output_tokens,
			 cached_input_tokens, cache_write_input_tokens,
			 reasoning_tokens, timestamp)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, purpose, model, threadID, input, output, cacheRead,
		cacheWrite, reasoning, timestamp,
	)
	require.NoError(t, err)
}

func TestAlmaProviderDiscoverParseAndSubagents(t *testing.T) {
	t.Parallel()
	dbPath, conn := newAlmaTestDB(t)

	_, err := conn.Exec(
		`INSERT INTO workspaces (id, path, worktree_branch) VALUES (?, ?, ?)`,
		"ws_main", "/Users/alice/dev/demo", "feat/alma",
	)
	require.NoError(t, err)

	const (
		threadID  = "thr_main"
		taskID    = "task-abc"
		createdAt = "2026-11-12T05:29:00.000Z"
		updatedAt = "2026-11-12T05:30:10.000Z"
	)
	insertAlmaTestThread(t, conn, almaTestThread{
		id:          threadID,
		title:       "Ship Alma parser",
		model:       "claude-sonnet-4-5",
		effort:      "high",
		metadata:    `{"activePath":["m_user","m_tool","m_task","m_err","m_dyn"]}`,
		createdAt:   createdAt,
		updatedAt:   updatedAt,
		workspaceID: "ws_main",
	})

	insertAlmaTestMessage(t, conn, "m_user", threadID,
		"2026-11-12T05:30:00.000Z", "", "", map[string]any{
			"role": "user",
			"parts": []map[string]any{
				{"type": "text", "text": "Fix the login bug"},
			},
		})
	insertAlmaTestMessage(t, conn, "m_tool", threadID,
		"2026-11-12T05:30:02.000Z", "", "", map[string]any{
			"role": "assistant",
			"parts": []map[string]any{
				{"type": "step-start"},
				{"type": "reasoning", "text": "checking files"},
				{"type": "text", "text": "Let me look."},
				{
					"type":                "tool-Bash",
					"toolCallId":          "call_bash",
					"state":               "output-available",
					"input":               map[string]any{"command": "ls"},
					"output":              map[string]any{"stdout": "file.txt\n"},
					"executionStartedAt":  1794461401500,
					"executionDurationMs": 1200,
				},
			},
		})
	insertAlmaTestMessage(t, conn, "m_task", threadID,
		"2026-11-12T05:30:04.000Z", "", "", map[string]any{
			"role": "assistant",
			"parts": []map[string]any{
				{
					"type":       "tool-Task",
					"toolCallId": "call_task",
					"state":      "output-available",
					"input": map[string]any{
						"description": "Audit parser",
						"prompt":      "Read parser.go",
					},
					"output": map[string]any{"taskId": taskID},
				},
			},
		})
	insertAlmaTestMessage(t, conn, "m_err", threadID,
		"2026-11-12T05:30:06.000Z", "", "", map[string]any{
			"role": "assistant",
			"parts": []map[string]any{
				{
					"type":       "tool-Edit",
					"toolCallId": "call_edit",
					"state":      "output-error",
					"input":      map[string]any{"file_path": "main.go"},
					"errorText":  "permission denied",
				},
			},
		})
	insertAlmaTestMessage(t, conn, "m_dyn", threadID,
		"2026-11-12T05:30:07.000Z", "", "", map[string]any{
			"role": "assistant",
			"parts": []map[string]any{
				{
					"type":       "dynamic-tool",
					"toolName":   "read_file",
					"toolCallId": "call_dyn",
					"state":      "output-available",
					"input":      map[string]any{"file_path": "README.md"},
					"output":     map[string]any{"content": "hello"},
				},
			},
		})
	// A message on an abandoned branch is not listed in activePath and must
	// not be attached to the main session.
	insertAlmaTestMessage(t, conn, "m_abandoned", threadID,
		"2026-11-12T05:30:01.000Z", "", "", map[string]any{
			"role": "assistant",
			"parts": []map[string]any{
				{"type": "text", "text": "discarded draft"},
			},
		})

	subagentMeta := `{"subagentTaskId":"` + taskID +
		`","subagentModel":"gpt-5-mini","subagentEffort":"low"}`
	insertAlmaTestMessage(t, conn, "m_sub_user", threadID,
		"2026-11-12T05:30:05.000Z", subagentMeta, "call_task", map[string]any{
			"role": "user",
			"parts": []map[string]any{
				{"type": "text", "text": "Inspect the parser"},
			},
		})
	insertAlmaTestMessage(t, conn, "m_sub_asst", threadID,
		"2026-11-12T05:30:08.000Z", subagentMeta, "call_task", map[string]any{
			"role": "assistant",
			"parts": []map[string]any{
				{"type": "text", "text": "The parser is clean."},
			},
		})

	insertAlmaTestUsage(t, conn, "u_tool", "m_tool", threadID,
		"claude-sonnet-4-5", "anthropic",
		1000, 200, 300, 100, 50, "2026-11-12T05:30:02.000Z")
	insertAlmaTestUsage(t, conn, "u_sub", "m_sub_asst", threadID,
		"gpt-5-mini", "openai",
		500, 40, 100, 0, 10, "2026-11-12T05:30:08.000Z")
	insertAlmaTestAuxUsage(t, conn, "a_title", "title", threadID,
		"claude-haiku-4-5", 120, 30, 20, 0, 0,
		"2026-11-12T05:30:09.000Z")

	// Incognito threads, trashed threads, and empty threads never surface.
	insertAlmaTestThread(t, conn, almaTestThread{
		id: "thr_secret", title: "Secret", model: "claude-sonnet-4-5",
		effort: "high", createdAt: createdAt, updatedAt: updatedAt,
		incognito: true,
	})
	insertAlmaTestMessage(t, conn, "m_secret", "thr_secret",
		"2026-11-12T05:30:00.000Z", "", "", map[string]any{
			"role": "user",
			"parts": []map[string]any{
				{"type": "text", "text": "do not import"},
			},
		})
	insertAlmaTestThread(t, conn, almaTestThread{
		id: "thr_trashed", title: "Trashed", model: "claude-sonnet-4-5",
		effort: "high", createdAt: createdAt, updatedAt: updatedAt,
	})
	insertAlmaTestMessage(t, conn, "m_trashed", "thr_trashed",
		"2026-11-12T05:30:00.000Z", "", "", map[string]any{
			"role": "user",
			"parts": []map[string]any{
				{"type": "text", "text": "deleted"},
			},
		})
	_, err = conn.Exec(
		`INSERT INTO thread_trash (thread_id) VALUES (?)`, "thr_trashed",
	)
	require.NoError(t, err)
	insertAlmaTestThread(t, conn, almaTestThread{
		id: "thr_empty", title: "Empty", model: "claude-sonnet-4-5",
		effort: "high", createdAt: createdAt, updatedAt: updatedAt,
	})

	root := filepath.Dir(dbPath)
	provider, ok := NewProvider(AgentAlma, ProviderConfig{
		Roots: []string{root}, Machine: "devbox",
	})
	require.True(t, ok)

	discovered, err := provider.Discover(t.Context())
	require.NoError(t, err)
	require.Len(t, discovered, 1)
	assert.Equal(t, AgentAlma, discovered[0].Provider)
	assert.Equal(t, dbPath, discovered[0].DisplayPath)

	fingerprint, err := provider.Fingerprint(t.Context(), discovered[0])
	require.NoError(t, err)
	require.NotEmpty(t, fingerprint.Hash)

	outcome, err := provider.Parse(t.Context(), ParseRequest{
		Source: discovered[0], Machine: "devbox", Fingerprint: fingerprint,
	})
	require.NoError(t, err)
	require.True(t, outcome.ResultSetComplete)
	require.Len(t, outcome.Results, 2,
		"main session plus subagent session only")

	main := outcome.Results[0].Result
	mainSess := main.Session
	assert.Equal(t, "alma:"+threadID, mainSess.ID)
	assert.Equal(t, AgentAlma, mainSess.Agent)
	assert.Equal(t, "Ship Alma parser", mainSess.SessionName)
	assert.True(t, mainSess.SessionNamePresent)
	assert.Equal(t, "/Users/alice/dev/demo", mainSess.Cwd)
	assert.Equal(t, "feat/alma", mainSess.GitBranch)
	assert.Equal(t, "demo", mainSess.Project)
	assert.Equal(t, 1, mainSess.UserMessageCount)
	assert.Equal(t, "Fix the login bug", mainSess.FirstMessage)
	assert.Equal(t,
		time.Date(2026, 11, 12, 5, 30, 0, 0, time.UTC), mainSess.StartedAt)
	assert.Equal(t,
		time.Date(2026, 11, 12, 5, 30, 7, 0, time.UTC), mainSess.EndedAt,
		"the main session ends with its own last message")

	require.Len(t, mainSess.UsageEvents, 1)
	aux := mainSess.UsageEvents[0]
	assert.Equal(t, "aux_usage", aux.Source)
	assert.Equal(t, "aux:a_title", aux.DedupKey)
	assert.Equal(t, "claude-haiku-4-5", aux.Model)
	assert.Equal(t, 100, aux.InputTokens)
	assert.Equal(t, 30, aux.OutputTokens)
	assert.Equal(t, 20, aux.CacheReadInputTokens)
	assert.Equal(t, "alma:"+threadID, aux.SessionID)

	messages := main.Messages
	byID := make(map[string]ParsedMessage, len(messages))
	for _, message := range messages {
		byID[message.SourceUUID] = message
	}
	for i, message := range messages {
		assert.Equal(t, i, message.Ordinal)
	}
	assert.NotContains(t, byID, "m_abandoned",
		"messages outside activePath stay out of the main session")
	assert.NotContains(t, byID, "m_sub_user",
		"subagent rows split into their own session")

	toolMsg := byID["m_tool"]
	assert.Equal(t, "Let me look.", toolMsg.Content)
	assert.Equal(t, "checking files", toolMsg.ThinkingText)
	assert.True(t, toolMsg.HasThinking)
	assert.Equal(t, "claude-sonnet-4-5", toolMsg.Model)
	assert.Equal(t, "high", toolMsg.ReasoningEffort)
	require.Len(t, toolMsg.ToolCalls, 1)
	bash := toolMsg.ToolCalls[0]
	assert.Equal(t, "call_bash", bash.ToolUseID)
	assert.Equal(t, "Bash", bash.ToolName)
	assert.Equal(t, "Bash", bash.Category)
	assert.JSONEq(t, `{"command":"ls"}`, bash.InputJSON)
	require.Len(t, bash.ResultEvents, 1)
	assert.Equal(t, "completed", bash.ResultEvents[0].Status)
	assert.JSONEq(t, `{"stdout":"file.txt\n"}`, bash.ResultEvents[0].Content)
	assert.Equal(t,
		time.Date(2026, 11, 12, 5, 30, 2, 700_000_000, time.UTC),
		bash.ResultEvents[0].Timestamp)

	var usage map[string]int
	require.NoError(t, json.Unmarshal(toolMsg.TokenUsage, &usage))
	assert.Equal(t, 600, usage["input_tokens"],
		"input_tokens excludes cached and cache-write input")
	assert.Equal(t, 200, usage["output_tokens"])
	assert.Equal(t, 50, usage["reasoning_tokens"])
	assert.Equal(t, 300, usage["cache_read_input_tokens"])
	assert.Equal(t, 100, usage["cache_creation_input_tokens"])
	assert.Equal(t, 1000, toolMsg.ContextTokens)
	assert.Equal(t, 200, toolMsg.OutputTokens)
	assert.Equal(t, "anthropic", toolMsg.ProviderID)

	taskMsg := byID["m_task"]
	require.Len(t, taskMsg.ToolCalls, 1)
	taskCall := taskMsg.ToolCalls[0]
	assert.Equal(t, "Task", taskCall.ToolName)
	assert.Equal(t, "Task", taskCall.Category)
	assert.Equal(t, "alma:"+threadID+":subagent:"+taskID,
		taskCall.SubagentSessionID,
		"the Task call links to the subagent session")

	errMsg := byID["m_err"]
	require.Len(t, errMsg.ToolCalls, 1)
	require.Len(t, errMsg.ToolCalls[0].ResultEvents, 1)
	assert.Equal(t, "errored", errMsg.ToolCalls[0].ResultEvents[0].Status)
	assert.Equal(t, "permission denied",
		errMsg.ToolCalls[0].ResultEvents[0].Content)

	dynMsg := byID["m_dyn"]
	require.Len(t, dynMsg.ToolCalls, 1)
	assert.Equal(t, "read_file", dynMsg.ToolCalls[0].ToolName)
	assert.Equal(t, "Read", dynMsg.ToolCalls[0].Category)

	child := outcome.Results[1].Result
	childSess := child.Session
	assert.Equal(t, "alma:"+threadID+":subagent:"+taskID, childSess.ID)
	assert.Equal(t, "alma:"+threadID, childSess.ParentSessionID)
	assert.Equal(t, RelSubagent, childSess.RelationshipType)
	assert.Equal(t, "Audit parser", childSess.SessionName)
	assert.True(t, childSess.SessionNamePresent)
	assert.Equal(t, "/Users/alice/dev/demo", childSess.Cwd)

	require.Len(t, child.Messages, 3)
	for i, message := range child.Messages {
		assert.Equal(t, i, message.Ordinal)
	}
	assert.Equal(t, RoleUser, child.Messages[0].Role)
	assert.Equal(t, "Read parser.go", child.Messages[0].Content)
	assert.Equal(t, "task:"+taskID+":prompt", child.Messages[0].SourceUUID)
	assert.Equal(t, "Inspect the parser", child.Messages[1].Content)
	assert.Equal(t, "The parser is clean.", child.Messages[2].Content)
	assert.Equal(t, "gpt-5-mini", child.Messages[2].Model)
	assert.Equal(t, "low", child.Messages[2].ReasoningEffort)

	var childUsage map[string]int
	require.NoError(t, json.Unmarshal(child.Messages[2].TokenUsage, &childUsage))
	assert.Equal(t, 400, childUsage["input_tokens"])
	assert.Equal(t, 40, childUsage["output_tokens"])
	assert.Equal(t, 10, childUsage["reasoning_tokens"])
	assert.Equal(t, 100, childUsage["cache_read_input_tokens"])
	assert.Equal(t, 500, child.Messages[2].ContextTokens)
}

func TestAlmaProviderActivePathFallbackAndOrdering(t *testing.T) {
	t.Parallel()
	dbPath, conn := newAlmaTestDB(t)
	const threadID = "thr_order"
	insertAlmaTestThread(t, conn, almaTestThread{
		id: threadID, title: "Ordering", model: "m", effort: "high",
		createdAt: "2026-11-12T05:29:00.000Z",
		updatedAt: "2026-11-12T05:30:10.000Z",
		// A dangling ID invalidates the whole active path, so every main row
		// is kept and timestamp order applies.
		metadata: `{"activePath":["m_late","missing-row"]}`,
	})
	insertAlmaTestMessage(t, conn, "m_late", threadID,
		"2026-11-12T05:30:05.000Z", "", "", map[string]any{
			"role": "assistant",
			"parts": []map[string]any{
				{"type": "text", "text": "second"},
			},
		})
	insertAlmaTestMessage(t, conn, "m_early", threadID,
		"2026-11-12T05:30:01.000Z", "", "", map[string]any{
			"role": "user",
			"parts": []map[string]any{
				{"type": "text", "text": "first"},
			},
		})

	provider, ok := NewProvider(AgentAlma, ProviderConfig{
		Roots: []string{filepath.Dir(dbPath)}, Machine: "devbox",
	})
	require.True(t, ok)
	discovered, err := provider.Discover(t.Context())
	require.NoError(t, err)
	require.Len(t, discovered, 1)
	outcome, err := provider.Parse(t.Context(), ParseRequest{
		Source: discovered[0], Machine: "devbox",
	})
	require.NoError(t, err)
	require.Len(t, outcome.Results, 1)
	messages := outcome.Results[0].Result.Messages
	require.Len(t, messages, 2)
	assert.Equal(t, "first", messages[0].Content)
	assert.Equal(t, "second", messages[1].Content)
}

func TestAlmaProviderContextTokensUseLastRequestUsage(t *testing.T) {
	t.Parallel()
	dbPath, conn := newAlmaTestDB(t)
	const threadID = "thr_context"
	insertAlmaTestThread(t, conn, almaTestThread{
		id: threadID, title: "Context", model: "m", effort: "high",
		createdAt: "2026-11-12T05:29:00.000Z",
		updatedAt: "2026-11-12T05:30:10.000Z",
	})
	insertAlmaTestMessage(t, conn, "m_ctx", threadID,
		"2026-11-12T05:30:00.000Z",
		`{"usage":{"inputTokens":4500,"outputTokens":60,"cachedInputTokens":4000}}`,
		"", map[string]any{
			"role": "assistant",
			"parts": []map[string]any{
				{"type": "text", "text": "Done."},
			},
		})
	insertAlmaTestUsage(t, conn, "u_ctx", "m_ctx", threadID,
		"m", "anthropic", 10000, 500, 8000, 0, 100,
		"2026-11-12T05:30:00.000Z")

	provider, ok := NewProvider(AgentAlma, ProviderConfig{
		Roots: []string{filepath.Dir(dbPath)}, Machine: "devbox",
	})
	require.True(t, ok)
	discovered, err := provider.Discover(t.Context())
	require.NoError(t, err)
	require.Len(t, discovered, 1)
	outcome, err := provider.Parse(t.Context(), ParseRequest{
		Source: discovered[0], Machine: "devbox",
	})
	require.NoError(t, err)
	require.Len(t, outcome.Results, 1)
	messages := outcome.Results[0].Result.Messages
	require.Len(t, messages, 1)
	assert.Equal(t, 4500, messages[0].ContextTokens,
		"ContextTokens reflects the last request instead of summed calls")

	var usage map[string]int
	require.NoError(t, json.Unmarshal(messages[0].TokenUsage, &usage))
	assert.Equal(t, 2000, usage["input_tokens"])
	assert.Equal(t, 500, usage["output_tokens"])
}

func TestAlmaProviderActivePathOrderWinsOverTimestamp(t *testing.T) {
	t.Parallel()
	dbPath, conn := newAlmaTestDB(t)
	const threadID = "thr_branch"
	insertAlmaTestThread(t, conn, almaTestThread{
		id: threadID, title: "Branches", model: "m", effort: "high",
		createdAt: "2026-11-12T05:29:00.000Z",
		updatedAt: "2026-11-12T05:30:10.000Z",
		metadata:  `{"activePath":["m_b","m_a"]}`,
	})
	insertAlmaTestMessage(t, conn, "m_a", threadID,
		"2026-11-12T05:30:01.000Z", "", "", map[string]any{
			"role": "user",
			"parts": []map[string]any{
				{"type": "text", "text": "first by time"},
			},
		})
	insertAlmaTestMessage(t, conn, "m_b", threadID,
		"2026-11-12T05:30:05.000Z", "", "", map[string]any{
			"role": "assistant",
			"parts": []map[string]any{
				{"type": "text", "text": "second by time"},
			},
		})

	provider, ok := NewProvider(AgentAlma, ProviderConfig{
		Roots: []string{filepath.Dir(dbPath)}, Machine: "devbox",
	})
	require.True(t, ok)
	discovered, err := provider.Discover(t.Context())
	require.NoError(t, err)
	require.Len(t, discovered, 1)
	outcome, err := provider.Parse(t.Context(), ParseRequest{
		Source: discovered[0], Machine: "devbox",
	})
	require.NoError(t, err)
	require.Len(t, outcome.Results, 1)
	messages := outcome.Results[0].Result.Messages
	require.Len(t, messages, 2)
	assert.Equal(t, "second by time", messages[0].Content)
	assert.Equal(t, 0, messages[0].Ordinal)
	assert.Equal(t, "first by time", messages[1].Content)
	assert.Equal(t, 1, messages[1].Ordinal)
}

func TestAlmaProviderFindSourceAndFingerprint(t *testing.T) {
	t.Parallel()
	dbPath, conn := newAlmaTestDB(t)
	const threadID = "thr_fp"
	insertAlmaTestThread(t, conn, almaTestThread{
		id: threadID, title: "Fingerprint", model: "m", effort: "high",
		createdAt: "2026-11-12T05:29:00.000Z",
		updatedAt: "2026-11-12T05:30:10.000Z",
	})
	insertAlmaTestMessage(t, conn, "m_1", threadID,
		"2026-11-12T05:30:00.000Z", "", "", map[string]any{
			"role": "user",
			"parts": []map[string]any{
				{"type": "text", "text": "hello"},
			},
		})

	provider, ok := NewProvider(AgentAlma, ProviderConfig{
		Roots: []string{filepath.Dir(dbPath)}, Machine: "devbox",
	})
	require.True(t, ok)

	virtualPath := VirtualSourcePath(dbPath, threadID)
	found, ok, err := provider.FindSource(t.Context(), FindSourceRequest{
		FullSessionID: "devbox~alma:" + threadID,
	})
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, virtualPath, found.DisplayPath)

	fingerprint, err := provider.Fingerprint(t.Context(), found)
	require.NoError(t, err)
	assert.Equal(t, virtualPath, fingerprint.Key)
	assert.NotZero(t, fingerprint.MTimeNS)
	require.NotEmpty(t, fingerprint.Hash)
	token, ok := almaStoredToken(fingerprint.Hash)
	assert.True(t, ok)
	assert.NotEmpty(t, token)

	// An equal-length content edit that leaves updated_at untouched still
	// changes the member fingerprint.
	_, err = conn.Exec(
		`UPDATE chat_messages SET message = ? WHERE id = 'm_1'`,
		`{"role":"user","parts":[{"type":"text","text":"HELLO"}]}`,
	)
	require.NoError(t, err)
	changed, err := provider.Fingerprint(t.Context(), found)
	require.NoError(t, err)
	assert.NotEqual(t, fingerprint.Hash, changed.Hash)

	// A vanished thread fingerprints as keyed-empty, not an error.
	ghost := found
	if src, ok := ghost.Opaque.(multiSessionSource); ok {
		src.MemberID = "thr_missing"
		src.Path = VirtualSourcePath(dbPath, "thr_missing")
		ghost.Opaque = src
	}
	ghostFingerprint, err := provider.Fingerprint(t.Context(), ghost)
	require.NoError(t, err)
	assert.Empty(t, ghostFingerprint.Hash)
}

func TestAlmaProviderUnsupportedSchemaNonDestructive(t *testing.T) {
	t.Parallel()
	dbPath := filepath.Join(t.TempDir(), AlmaDBRelPath)
	conn, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Exec(`CREATE TABLE unrelated (id TEXT)`)
	require.NoError(t, err)

	provider, ok := NewProvider(AgentAlma, ProviderConfig{
		Roots: []string{filepath.Dir(dbPath)}, Machine: "devbox",
	})
	require.True(t, ok)
	discovered, err := provider.Discover(t.Context())
	require.NoError(t, err)
	require.Len(t, discovered, 1)

	outcome, err := provider.Parse(t.Context(), ParseRequest{
		Source: discovered[0], Machine: "devbox",
	})
	require.NoError(t, err)
	assert.True(t, outcome.ResultSetComplete)
	assert.Equal(t, SkipUnsupportedSource, outcome.SkipReason)
	assert.Empty(t, outcome.Results)
}

func TestAlmaWatchPlanAndPathClassification(t *testing.T) {
	t.Parallel()
	dbPath, _ := newAlmaTestDB(t)
	root := filepath.Dir(dbPath)

	provider, ok := NewProvider(AgentAlma, ProviderConfig{
		Roots: []string{root}, Machine: "devbox",
	})
	require.True(t, ok)
	plan, err := provider.WatchPlan(t.Context())
	require.NoError(t, err)
	require.Len(t, plan.Roots, 1)
	assert.Equal(t, root, plan.Roots[0].Path)
	assert.False(t, plan.Roots[0].Recursive)
	assert.Equal(t,
		[]string{"chat_threads.db", "chat_threads.db-*"},
		plan.Roots[0].IncludeGlobs)

	match, ok := almaClassifyPath(root, dbPath, true)
	require.True(t, ok)
	assert.Equal(t, dbPath, match.Container)
	assert.Empty(t, match.MemberID)

	if _, ok := almaClassifyPath(root, dbPath+"-shm", true); ok {
		t.Fatal("reader-owned -shm events must be ignored")
	}

	memberPath := VirtualSourcePath(dbPath, "thr_1")
	match, ok = almaClassifyPath(root, memberPath, true)
	require.True(t, ok)
	assert.Equal(t, "thr_1", match.MemberID)
	assert.Equal(t, dbPath, match.Container)

	if _, ok := almaClassifyPath(root, filepath.Join(root, "other.db"), true); ok {
		t.Fatal("unrelated files must not classify as Alma containers")
	}
}

func TestAlmaRegistryEntry(t *testing.T) {
	t.Parallel()
	def, ok := AgentByType(AgentAlma)
	require.True(t, ok, "AgentAlma missing from Registry")
	assert.Equal(t, "alma", string(def.Type))
	assert.Equal(t, "Alma", def.DisplayName)
	assert.Equal(t, "ALMA_DATA_DIR", def.EnvVar)
	assert.Equal(t, "alma_dirs", def.ConfigKey)
	assert.Equal(t, "alma:", def.IDPrefix)
	assert.True(t, def.FileBased)
	assert.True(t, def.RemoteSyncExcluded)
	assert.True(t, def.PeriodicReconcile)
	assert.Equal(t, []string{
		"Library/Application Support/alma",
		".config/alma",
		"AppData/Roaming/alma",
	}, def.DefaultDirs)
}
