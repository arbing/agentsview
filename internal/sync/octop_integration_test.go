package sync_test

import (
	"database/sql"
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

const octopSyncTestDDL = `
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

func newOctopSyncDB(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(dbPath), 0o755))
	conn, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.Exec(octopSyncTestDDL)
	require.NoError(t, err)
	return conn
}

func seedOctopSyncThread(
	t *testing.T, conn *sql.DB, threadID, title string,
) {
	t.Helper()
	_, err := conn.Exec(`
		INSERT INTO threads (thread_id, title, created_at, last_active, model_ref)
		VALUES (?, ?, 1793085718, 1793085729, 'deepseek-flash')`,
		threadID, title)
	require.NoError(t, err)
	_, err = conn.Exec(`
		INSERT INTO thread_messages (thread_id, seq, message_id, role, message_json, created_at)
		VALUES (?, 1, 'm1', 'human', '{"type":"human","data":{"type":"human","content":"Hello"}}', 1793085719)`,
		threadID)
	require.NoError(t, err)
	_, err = conn.Exec(`
		INSERT INTO thread_messages (thread_id, seq, message_id, role, message_json, created_at)
		VALUES (?, 2, 'm2', 'ai', '{"type":"ai","data":{"type":"ai","content":"Reply body"}}', 1793085720)`,
		threadID)
	require.NoError(t, err)
}

func newOctopSyncEngine(
	t *testing.T, root string,
) (*sync.Engine, *db.DB) {
	t.Helper()
	database := dbtest.OpenTestDB(t)
	engine := sync.NewEngine(t.Context(), database, sync.EngineConfig{
		AgentDirs: map[parser.AgentType][]string{
			parser.AgentOctop: {root},
		},
		Machine: "local",
	})
	return engine, database
}

func TestSyncOctopSessions(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dbPath := filepath.Join(root, parser.OctopDBRelPath)
	conn := newOctopSyncDB(t, dbPath)
	const threadID = "thr_octop_sync"
	seedOctopSyncThread(t, conn, threadID, "Octop sync thread")

	engine, database := newOctopSyncEngine(t, root)
	run := engine.SyncAll(t.Context(), nil)
	require.Equal(t, 1, run.Synced)
	require.Equal(t, 0, run.Failed)

	sess, err := database.GetSessionFull(t.Context(), "octop:"+threadID)
	require.NoError(t, err)
	require.NotNil(t, sess)
	require.NotNil(t, sess.SessionName)
	assert.Equal(t, "Octop sync thread", *sess.SessionName)
	assert.Nil(t, sess.SourceMissingAt)

	msgs, err := database.GetAllMessages(t.Context(), "octop:"+threadID)
	require.NoError(t, err)
	require.Len(t, msgs, 2)
}

func TestSyncOctopDeletedThreadMarksSourceMissingAndPreservesTranscript(
	t *testing.T,
) {
	t.Parallel()
	root := t.TempDir()
	dbPath := filepath.Join(root, parser.OctopDBRelPath)
	conn := newOctopSyncDB(t, dbPath)
	seedOctopSyncThread(t, conn, "thr_deleted", "Deleted thread")
	seedOctopSyncThread(t, conn, "thr_surviving", "Surviving thread")

	engine, database := newOctopSyncEngine(t, root)
	require.Equal(t, 2, engine.SyncAll(t.Context(), nil).Synced)

	beforeDelete, err := database.GetSessionFull(t.Context(), "octop:thr_deleted")
	require.NoError(t, err)
	require.NotNil(t, beforeDelete)

	_, err = conn.Exec(`DELETE FROM thread_messages WHERE thread_id = ?`, "thr_deleted")
	require.NoError(t, err)
	_, err = conn.Exec(`DELETE FROM threads WHERE thread_id = ?`, "thr_deleted")
	require.NoError(t, err)

	engine.SyncPaths([]string{dbPath})

	archived, err := database.GetSessionFull(t.Context(), "octop:thr_deleted")
	require.NoError(t, err)
	assertSourceMissingState(t, archived)
	assert.Equal(t, beforeDelete.MessageCount, archived.MessageCount,
		"source loss must retain the archived transcript")

	surviving, err := database.GetSessionFull(t.Context(), "octop:thr_surviving")
	require.NoError(t, err)
	require.NotNil(t, surviving)
	assert.Nil(t, surviving.SourceMissingAt)
}

func TestSyncOctopRemovedDatabasePreservesSessions(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dbPath := filepath.Join(root, parser.OctopDBRelPath)
	conn := newOctopSyncDB(t, dbPath)
	seedOctopSyncThread(t, conn, "thr_archived", "Archived thread")

	engine, database := newOctopSyncEngine(t, root)
	require.Equal(t, 1, engine.SyncAll(t.Context(), nil).Synced)
	require.NoError(t, conn.Close())
	require.NoError(t, os.Remove(dbPath))

	engine.SyncPaths([]string{dbPath})

	sess, err := database.GetSession(t.Context(), "octop:thr_archived")
	require.NoError(t, err)
	assert.NotNil(t, sess,
		"removing octop.db must not delete already-synced sessions")
}

func TestSyncOctopContentEditWithUnchangedTimestampReparses(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dbPath := filepath.Join(root, parser.OctopDBRelPath)
	conn := newOctopSyncDB(t, dbPath)
	const threadID = "thr_edit"
	seedOctopSyncThread(t, conn, threadID, "Edit thread")

	engine, database := newOctopSyncEngine(t, root)
	require.Equal(t, 1, engine.SyncAll(t.Context(), nil).Synced)

	// Rewrite the message body with the same length and leave last_active untouched.
	_, err := conn.Exec(
		`UPDATE thread_messages SET message_json = ? WHERE seq = 2`,
		`{"type":"ai","data":{"type":"ai","content":"Edited body"}}`,
	)
	require.NoError(t, err)

	run := engine.SyncAll(t.Context(), nil)
	require.Equal(t, 1, run.Synced)
	require.Equal(t, 0, run.Failed)
	messages, err := database.GetAllMessages(t.Context(), "octop:"+threadID)
	require.NoError(t, err)
	require.Len(t, messages, 2)
	assert.Equal(t, "Edited body", messages[1].Content)
}
