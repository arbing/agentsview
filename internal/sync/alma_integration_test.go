package sync_test

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/sync"
)

const almaSyncTestDDL = `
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

func newAlmaSyncDB(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(dbPath), 0o755))
	conn, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.Exec(almaSyncTestDDL)
	require.NoError(t, err)
	return conn
}

func insertAlmaSyncThread(
	t *testing.T, conn *sql.DB, id, title, metadata string,
) {
	t.Helper()
	if metadata == "" {
		metadata = "{}"
	}
	_, err := conn.Exec(`
		INSERT INTO chat_threads
			(id, title, model, reasoning_effort, metadata, created_at,
			 updated_at, is_incognito, workspace_id)
		VALUES (?, ?, 'claude-sonnet-4-5', 'high', ?,
		        '2026-11-12T05:29:00.000Z', '2026-11-12T05:30:10.000Z', 0, NULL)`,
		id, title, metadata)
	require.NoError(t, err)
}

func insertAlmaSyncMessage(
	t *testing.T, conn *sql.DB,
	id, threadID, timestamp, metadata, parentToolCallID string,
	message map[string]any,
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
		id, threadID, string(raw), timestamp, metadata, parent)
	require.NoError(t, err)
}

func newAlmaSyncEngine(
	t *testing.T, root string,
) (*sync.Engine, *db.DB) {
	t.Helper()
	database := dbtest.OpenTestDB(t)
	engine := sync.NewEngine(t.Context(), database, sync.EngineConfig{
		AgentDirs: map[parser.AgentType][]string{
			parser.AgentAlma: {root},
		},
		Machine: "local",
	})
	return engine, database
}

func seedAlmaThreadWithSubagent(t *testing.T, conn *sql.DB, threadID, title string) {
	t.Helper()
	const taskID = "task-1"
	insertAlmaSyncThread(t, conn, threadID, title,
		`{"activePath":["m_user","m_task"]}`)
	insertAlmaSyncMessage(t, conn, "m_user-"+threadID, threadID,
		"2026-11-12T05:30:00.000Z", "", "", map[string]any{
			"role": "user",
			"parts": []map[string]any{
				{"type": "text", "text": "Fix the login bug in " + threadID},
			},
		})
	insertAlmaSyncMessage(t, conn, "m_task-"+threadID, threadID,
		"2026-11-12T05:30:02.000Z", "", "", map[string]any{
			"role": "assistant",
			"parts": []map[string]any{{
				"type":       "tool-Task",
				"toolCallId": "call_" + threadID,
				"state":      "output-available",
				"input": map[string]any{
					"description": "Audit " + threadID,
					"prompt":      "Read parser.go for " + threadID,
				},
				"output": map[string]any{"taskId": taskID},
			}},
		})
	subMeta := `{"subagentTaskId":"` + taskID +
		`","subagentModel":"gpt-5-mini","subagentEffort":"low"}`
	insertAlmaSyncMessage(t, conn, "m_sub-"+threadID, threadID,
		"2026-11-12T05:30:05.000Z", subMeta, "call_"+threadID, map[string]any{
			"role": "assistant",
			"parts": []map[string]any{
				{"type": "text", "text": "subagent report for " + threadID},
			},
		})
}

func TestSyncAlmaSessionsAndSubagents(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dbPath := filepath.Join(root, parser.AlmaDBRelPath)
	conn := newAlmaSyncDB(t, dbPath)
	const threadID = "thr_alma_sync"
	seedAlmaThreadWithSubagent(t, conn, threadID, "Alma sync thread")

	engine, database := newAlmaSyncEngine(t, root)
	run := engine.SyncAll(t.Context(), nil)
	assert.Equal(t, 2, run.Synced,
		"main thread and its subagent session sync")

	main, err := database.GetSessionFull(t.Context(), "alma:"+threadID)
	require.NoError(t, err)
	require.NotNil(t, main)
	require.NotNil(t, main.SessionName)
	assert.Equal(t, "Alma sync thread", *main.SessionName)
	assert.Nil(t, main.SourceMissingAt)

	childID := "alma:" + threadID + ":subagent:task-1"
	child, err := database.GetSessionFull(t.Context(), childID)
	require.NoError(t, err)
	require.NotNil(t, child)
	require.NotNil(t, child.ParentSessionID)
	assert.Equal(t, "alma:"+threadID, *child.ParentSessionID)
	assert.Equal(t, string(parser.RelSubagent), child.RelationshipType)

	childMsgs, err := database.GetAllMessages(t.Context(), childID)
	require.NoError(t, err)
	require.NotEmpty(t, childMsgs)
}

func TestSyncAlmaDeletedThreadMarksSourceMissingAndPreservesTranscript(
	t *testing.T,
) {
	t.Parallel()
	root := t.TempDir()
	dbPath := filepath.Join(root, parser.AlmaDBRelPath)
	conn := newAlmaSyncDB(t, dbPath)
	seedAlmaThreadWithSubagent(t, conn, "thr_deleted", "Deleted thread")
	seedAlmaThreadWithSubagent(t, conn, "thr_surviving", "Surviving thread")

	engine, database := newAlmaSyncEngine(t, root)
	require.Equal(t, 4, engine.SyncAll(t.Context(), nil).Synced,
		"two main threads and their two subagent sessions")

	beforeDelete, err := database.GetSessionFull(
		t.Context(), "alma:thr_deleted",
	)
	require.NoError(t, err)
	require.NotNil(t, beforeDelete)

	_, err = conn.Exec(
		`DELETE FROM chat_messages WHERE thread_id = ?`, "thr_deleted",
	)
	require.NoError(t, err)
	_, err = conn.Exec(
		`DELETE FROM chat_threads WHERE id = ?`, "thr_deleted",
	)
	require.NoError(t, err)

	engine.SyncPaths([]string{dbPath})

	archived, err := database.GetSessionFull(
		t.Context(), "alma:thr_deleted",
	)
	require.NoError(t, err)
	assertSourceMissingState(t, archived)
	assert.Equal(t, beforeDelete.MessageCount, archived.MessageCount,
		"source loss must retain the archived transcript")

	surviving, err := database.GetSessionFull(
		t.Context(), "alma:thr_surviving",
	)
	require.NoError(t, err)
	require.NotNil(t, surviving)
	assert.Nil(t, surviving.SourceMissingAt)
}

func TestSyncAlmaRemovedDatabasePreservesSessions(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dbPath := filepath.Join(root, parser.AlmaDBRelPath)
	conn := newAlmaSyncDB(t, dbPath)
	seedAlmaThreadWithSubagent(t, conn, "thr_archived", "Archived thread")

	engine, database := newAlmaSyncEngine(t, root)
	require.Equal(t, 2, engine.SyncAll(t.Context(), nil).Synced)
	require.NoError(t, conn.Close())
	require.NoError(t, os.Remove(dbPath))

	engine.SyncPaths([]string{dbPath})

	sess, err := database.GetSession(t.Context(), "alma:thr_archived")
	require.NoError(t, err)
	assert.NotNil(t, sess,
		"removing chat_threads.db must not delete already-synced sessions")
}

func TestSyncAlmaContentEditWithUnchangedTimestampReparses(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dbPath := filepath.Join(root, parser.AlmaDBRelPath)
	conn := newAlmaSyncDB(t, dbPath)
	const threadID = "thr_edit"
	insertAlmaSyncThread(t, conn, threadID, "Edit thread", "")
	insertAlmaSyncMessage(t, conn, "m_user", threadID,
		"2026-11-12T05:30:00.000Z", "", "", map[string]any{
			"role": "user",
			"parts": []map[string]any{
				{"type": "text", "text": "first version"},
			},
		})

	engine, database := newAlmaSyncEngine(t, root)
	require.Equal(t, 1, engine.SyncAll(t.Context(), nil).Synced)

	// Rewrite the message body with the same length and leave both the
	// message timestamp and thread updated_at untouched.
	raw, err := json.Marshal(map[string]any{
		"role": "user",
		"parts": []map[string]any{
			{"type": "text", "text": "secnd version"},
		},
	})
	require.NoError(t, err)
	_, err = conn.Exec(
		`UPDATE chat_messages SET message = ? WHERE id = 'm_user'`,
		string(raw),
	)
	require.NoError(t, err)

	require.Equal(t, 1, engine.SyncAll(t.Context(), nil).Synced)
	messages, err := database.GetAllMessages(t.Context(), "alma:"+threadID)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	assert.Equal(t, "secnd version", messages[0].Content)
}
