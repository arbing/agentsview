// ABOUTME: Tests for the Octop octop.db parser: thread parsing, tool calls,
// ABOUTME: usage mapping, fingerprints, and provider source methods.
package parser

import (
	"database/sql"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// octopTestDDL mirrors the subset of Octop's octop.db schema that the parser
// requires. Values in fixtures are synthetic.
const octopTestDDL = `
CREATE TABLE threads (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	thread_id TEXT NOT NULL UNIQUE,
	agent_id TEXT NOT NULL DEFAULT 'agent_test',
	user_id INTEGER NOT NULL DEFAULT 1,
	channel_type TEXT NOT NULL DEFAULT 'web',
	session_key TEXT NOT NULL DEFAULT '',
	title TEXT,
	pinned INTEGER NOT NULL DEFAULT 0,
	last_active INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL DEFAULT 0,
	model_ref TEXT,
	reasoning_mode TEXT,
	reasoning_effort TEXT,
	artifacts TEXT NOT NULL DEFAULT '[]',
	conversation_mode TEXT
);
CREATE TABLE thread_messages (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	thread_id TEXT NOT NULL,
	seq INTEGER NOT NULL,
	message_id TEXT,
	role TEXT NOT NULL,
	message_json TEXT NOT NULL,
	created_at INTEGER NOT NULL DEFAULT 0
);
`

func newOctopTestDB(t *testing.T) (string, *sql.DB) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), OctopDBRelPath)
	conn, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.Exec(octopTestDDL)
	require.NoError(t, err)
	return dbPath, conn
}

func insertOctopTestThread(
	t *testing.T, conn *sql.DB, threadID, title, modelRef string, createdAt, lastActive int64,
) {
	t.Helper()
	_, err := conn.Exec(`
		INSERT INTO threads (thread_id, agent_id, title, created_at, last_active, model_ref)
		VALUES (?, 'agent_test', ?, ?, ?, ?)`,
		threadID, title, createdAt, lastActive, modelRef)
	require.NoError(t, err)
}

func insertOctopTestMessage(
	t *testing.T, conn *sql.DB, threadID string, seq int64,
	role, messageJSON string, createdAt int64,
) {
	t.Helper()
	_, err := conn.Exec(`
		INSERT INTO thread_messages (thread_id, seq, message_id, role, message_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		threadID, seq, threadID+"-m", role, messageJSON, createdAt)
	require.NoError(t, err)
}

func TestOctopParseThreadMessagesAndUsage(t *testing.T) {
	t.Parallel()
	dbPath, conn := newOctopTestDB(t)
	const threadID = "thr_01OCTOPTEST"
	insertOctopTestThread(t, conn, threadID, "Container check", "local/deepseek-flash", 1793085718, 1793085729)

	insertOctopTestMessage(t, conn, threadID, 1, "human",
		`{"type":"human","data":{"type":"human","content":"Check docker status"}}`, 1793085719)
	insertOctopTestMessage(t, conn, threadID, 2, "ai",
		`{"type":"ai","data":{"type":"ai","content":"Checking now.",`+
			`"reasoning_content":"Need to inspect containers",`+
			`"tool_calls":[{"name":"execute","args":{"command":"docker ps"},"id":"call_1","type":"tool_call"}],`+
			`"usage_metadata":{"input_tokens":1000,"output_tokens":50,"total_tokens":1050,`+
			`"input_token_details":{"cache_read":400,"cache_creation":100},`+
			`"output_token_details":{"reasoning":20}},`+
			`"response_metadata":{"model_name":"deepseek-flash"}}}`, 1793085721)
	insertOctopTestMessage(t, conn, threadID, 3, "tool",
		`{"type":"tool","data":{"type":"tool","name":"execute","tool_call_id":"call_1","status":"success","content":"CONTAINER ID abc"}}`, 1793085722)
	insertOctopTestMessage(t, conn, threadID, 4, "ai",
		`{"type":"ai","data":{"type":"ai","content":"All containers healthy.",`+
			`"usage_metadata":{"input_tokens":1200,"output_tokens":30,`+
			`"input_token_details":{"cache_read":900}},"response_metadata":{"model_name":"deepseek-flash"}}}`, 1793085723)
	// Block-list content and null usage_metadata on a human row.
	insertOctopTestMessage(t, conn, threadID, 5, "human",
		`{"type":"human","data":{"type":"human","content":[{"type":"text","text":"Thanks"}]}}`, 1793085724)

	provider, ok := NewProvider(AgentOctop, ProviderConfig{
		Roots: []string{filepath.Dir(dbPath)}, Machine: "devbox",
	})
	require.True(t, ok)

	discovered, err := provider.Discover(t.Context())
	require.NoError(t, err)
	require.Len(t, discovered, 1)
	assert.Equal(t, dbPath, discovered[0].DisplayPath)

	outcome, err := provider.Parse(t.Context(), ParseRequest{
		Source: discovered[0], Machine: "devbox",
	})
	require.NoError(t, err)
	require.True(t, outcome.ResultSetComplete)
	require.Len(t, outcome.Results, 1)

	res := outcome.Results[0].Result
	assert.Equal(t, "octop:"+threadID, res.Session.ID)
	assert.Equal(t, AgentOctop, res.Session.Agent)
	assert.Equal(t, "devbox", res.Session.Machine)
	assert.Equal(t, "Container check", res.Session.SessionName)
	assert.Equal(t, "octop", res.Session.Project)
	assert.NotEmpty(t, res.Session.File.Hash)
	assert.Contains(t, res.Session.File.Path, threadID)

	// Tool row is attached as a result event on the assistant call, not a separate message.
	require.Len(t, res.Messages, 4)
	m0, m1, m2, m3 := res.Messages[0], res.Messages[1], res.Messages[2], res.Messages[3]
	assert.Equal(t, RoleUser, m0.Role)
	assert.Equal(t, "Check docker status", m0.Content)

	assert.Equal(t, RoleAssistant, m1.Role)
	assert.Equal(t, "Checking now.", m1.Content)
	assert.Equal(t, "Need to inspect containers", m1.ThinkingText)
	assert.True(t, m1.HasThinking)
	assert.True(t, m1.HasToolUse)
	assert.Equal(t, "deepseek-flash", m1.Model)
	require.Len(t, m1.ToolCalls, 1)
	tc := m1.ToolCalls[0]
	assert.Equal(t, "call_1", tc.ToolUseID)
	assert.Equal(t, "execute", tc.ToolName)
	assert.Contains(t, tc.InputJSON, "docker ps")
	require.Len(t, tc.ResultEvents, 1)
	assert.Equal(t, "CONTAINER ID abc", tc.ResultEvents[0].Content)
	assert.Equal(t, "completed", tc.ResultEvents[0].Status)

	// TokenUsage: input_tokens 1000 - cache_read 400 - cache_creation 100 = 500 uncached.
	assert.Contains(t, string(m1.TokenUsage), `"input_tokens":500`)
	assert.Contains(t, string(m1.TokenUsage), `"cache_read_input_tokens":400`)
	assert.Contains(t, string(m1.TokenUsage), `"cache_creation_input_tokens":100`)
	assert.Contains(t, string(m1.TokenUsage), `"reasoning_tokens":20`)
	assert.Equal(t, 1000, m1.ContextTokens)
	assert.Equal(t, 50, m1.OutputTokens)
	assert.True(t, m1.HasContextTokens)
	assert.True(t, m1.HasOutputTokens)

	assert.Equal(t, RoleAssistant, m2.Role)
	assert.Contains(t, string(m2.TokenUsage), `"input_tokens":300`)
	assert.Equal(t, RoleUser, m3.Role)
	assert.Equal(t, "Thanks", m3.Content)

	for i, m := range res.Messages {
		assert.Equal(t, i, m.Ordinal)
	}
	assert.True(t, res.Session.HasTotalOutputTokens)
	assert.Equal(t, 80, res.Session.TotalOutputTokens)
	assert.True(t, res.Session.HasPeakContextTokens)
	assert.Equal(t, 1200, res.Session.PeakContextTokens)
}

func TestOctopOrphanToolMessageAndBadJSON(t *testing.T) {
	t.Parallel()
	dbPath, conn := newOctopTestDB(t)
	const threadID = "thr_01ORPHAN"
	insertOctopTestThread(t, conn, threadID, "Orphan tool", "deepseek-flash", 1793085718, 1793085720)

	insertOctopTestMessage(t, conn, threadID, 1, "human",
		`{"type":"human","data":{"type":"human","content":"hi"}}`, 1793085719)
	insertOctopTestMessage(t, conn, threadID, 2, "tool",
		`{"type":"tool","data":{"type":"tool","tool_call_id":"missing_call","status":"error","content":"boom"}}`, 1793085720)
	insertOctopTestMessage(t, conn, threadID, 3, "ai", `{"type":"ai","data":`, 1793085721)
	insertOctopTestMessage(t, conn, threadID, 4, "ai", `{"type":"ai","data":{"type":"ai","content":""}}`, 1793085722)

	provider, ok := NewProvider(AgentOctop, ProviderConfig{Roots: []string{filepath.Dir(dbPath)}})
	require.True(t, ok)
	discovered, err := provider.Discover(t.Context())
	require.NoError(t, err)
	outcome, err := provider.Parse(t.Context(), ParseRequest{Source: discovered[0]})
	require.NoError(t, err)
	require.Len(t, outcome.Results, 1)
	msgs := outcome.Results[0].Result.Messages
	require.Len(t, msgs, 2)
	assert.Equal(t, RoleTool, msgs[1].Role)
	assert.Equal(t, "boom", msgs[1].Content)
	// Fallback model comes from threads.model_ref stripped of its provider prefix.
	assert.Equal(t, "deepseek-flash", msgs[1].Model)
}

func TestOctopMemberSourceAndVirtualPaths(t *testing.T) {
	t.Parallel()
	dbPath, conn := newOctopTestDB(t)
	insertOctopTestThread(t, conn, "thr_a", "Thread A", "deepseek-flash", 1793085718, 1793085720)
	insertOctopTestMessage(t, conn, "thr_a", 1, "human",
		`{"type":"human","data":{"type":"human","content":"hello A"}}`, 1793085719)

	provider, ok := NewProvider(AgentOctop, ProviderConfig{Roots: []string{filepath.Dir(dbPath)}})
	require.True(t, ok)
	assert.True(t, IsOctopContainerSource(SourceRef{
		Provider: AgentOctop, DisplayPath: dbPath,
	}))

	virtPath := VirtualSourcePath(dbPath, "thr_a")
	assert.False(t, IsOctopContainerSource(SourceRef{
		Provider: AgentOctop, DisplayPath: virtPath,
	}))
	gotDB, gotMember, ok := parseOctopVirtualPath(virtPath)
	require.True(t, ok)
	assert.Equal(t, dbPath, gotDB)
	assert.Equal(t, "thr_a", gotMember)
	_, _, badOK := parseOctopVirtualPath(VirtualSourcePath(dbPath, "bad#id"))
	assert.False(t, badOK)

	outcome, err := provider.Parse(t.Context(), ParseRequest{
		Source: SourceRef{
			Provider:    AgentOctop,
			Key:         virtPath,
			DisplayPath: virtPath,
		},
	})
	require.NoError(t, err)
	require.Len(t, outcome.Results, 1)
	res := outcome.Results[0].Result
	assert.Equal(t, "octop:thr_a", res.Session.ID)

	var tokens []multiSessionMemberToken
	err = octopMemberTokens(t.Context(), multiSessionSource{Container: dbPath}, func(tok multiSessionMemberToken) error {
		tokens = append(tokens, tok)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, tokens, 1)
	stored, ok := octopStoredToken(res.Session.File.Hash)
	assert.True(t, ok)
	assert.Equal(t, tokens[0].Token, stored)

	found, err := octopMemberExists(t.Context(), dbPath, "thr_a")
	require.NoError(t, err)
	assert.True(t, found)
	found, err = octopMemberExists(t.Context(), dbPath, "missing")
	require.NoError(t, err)
	assert.False(t, found)
}

func TestOctopUnsupportedSchemaOutcome(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	conn, err := sql.Open("sqlite3", filepath.Join(root, OctopDBRelPath))
	require.NoError(t, err)
	_, err = conn.Exec(`CREATE TABLE threads (x TEXT)`)
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	provider, ok := NewProvider(AgentOctop, ProviderConfig{Roots: []string{root}})
	require.True(t, ok)
	outcome, err := provider.Parse(t.Context(), ParseRequest{
		Source: SourceRef{
			Provider:    AgentOctop,
			DisplayPath: filepath.Join(root, OctopDBRelPath),
		},
	})
	require.NoError(t, err)
	assert.Equal(t, SkipUnsupportedSource, outcome.SkipReason)
}
