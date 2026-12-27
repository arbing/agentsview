package parser

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"hash"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"
)

const (
	// AlmaDBRelPath is Alma's shared SQLite database relative to a data root.
	AlmaDBRelPath = "chat_threads.db"

	almaIDPrefix       = "alma:"
	almaSubagentMarker = ":subagent:"
)

type almaUnsupportedSchemaError struct {
	detail string
}

func (e *almaUnsupportedSchemaError) Error() string {
	return "unsupported Alma database schema: " + e.detail
}

type almaSchema struct {
	hasWorkspaces bool
	hasTrash      bool
}

type almaQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type almaThreadRow struct {
	ID              string
	Title           string
	Model           string
	ReasoningEffort string
	Metadata        string
	CreatedRaw      string
	UpdatedRaw      string
	IsIncognito     bool
	WorkspaceID     string
	CreatedAt       time.Time
	UpdatedAt       time.Time
	ActivePath      []string
}

type almaMessageRow struct {
	ID               string
	MessageJSON      string
	Metadata         string
	TimestampRaw     string
	Timestamp        time.Time
	ParentToolCallID string
	SubagentTaskID   string
	SubagentModel    string
	SubagentEffort   string
	ContextInput     int64
}

type almaUsageRow struct {
	ID           string
	MessageID    string
	Model        string
	ProviderID   string
	InputTotal   int64
	Output       int64
	CacheRead    int64
	CacheWrite   int64
	Reasoning    int64
	TimestampRaw string
	Timestamp    time.Time
}

type almaThreadData struct {
	Thread          almaThreadRow
	WorkspacePath   string
	WorkspaceBranch string
	Trashed         bool
	Messages        []almaMessageRow
	Usage           []almaUsageRow
	AuxUsage        []almaUsageRow
}

type almaStoredMessage struct {
	Role  string           `json:"role"`
	Parts []almaStoredPart `json:"parts"`
}

type almaStoredPart struct {
	Type                string         `json:"type"`
	Text                string         `json:"text"`
	ToolCallID          string         `json:"toolCallId"`
	State               string         `json:"state"`
	Input               jsontext.Value `json:"input"`
	Output              jsontext.Value `json:"output"`
	ExecutionStartedAt  int64          `json:"executionStartedAt"`
	ExecutionDurationMs int64          `json:"executionDurationMs"`
	ToolName            string         `json:"toolName"`
	ErrorText           string         `json:"errorText"`
}

type almaMessageMetadata struct {
	SubagentTaskID string `json:"subagentTaskId"`
	SubagentModel  string `json:"subagentModel"`
	SubagentEffort string `json:"subagentEffort"`
	Usage          struct {
		InputTokens int64 `json:"inputTokens"`
	} `json:"usage"`
}

type almaThreadMetadata struct {
	ActivePath []string `json:"activePath"`
}

type almaUsageAggregate struct {
	Rows       int
	Model      string
	ProviderID string
	InputTotal int64
	Output     int64
	CacheRead  int64
	CacheWrite int64
	Reasoning  int64
	Timestamp  time.Time
}

type almaTaskCallRef struct {
	MessageIndex int
	CallIndex    int
	MessageID    string
	ToolCallID   string
	TaskID       string
	Description  string
	Prompt       string
	Handoff      string
	Timestamp    time.Time
}

type almaDecodedRow struct {
	Row       almaMessageRow
	Message   ParsedMessage
	TaskCalls []almaTaskCallRef
}

type almaTaskInvocation struct {
	TaskID      string
	Description string
	Prompt      string
	Handoff     string
	Timestamp   time.Time
}

func almaDefaultDirs() []string {
	return []string{
		"Library/Application Support/alma",
		".config/alma",
		"AppData/Roaming/alma",
	}
}

func inspectAlmaSchema(ctx context.Context, q almaQueryer) (almaSchema, error) {
	required := map[string][]string{
		"chat_threads": {
			"id", "title", "model", "reasoning_effort", "metadata",
			"created_at", "updated_at", "is_incognito", "workspace_id",
		},
		"chat_messages": {
			"id", "thread_id", "message", "timestamp", "metadata",
			"parent_tool_call_id",
		},
		"usage_records": {
			"id", "message_id", "thread_id", "model", "provider_id",
			"input_tokens", "output_tokens", "cached_input_tokens",
			"cache_write_input_tokens", "reasoning_tokens", "timestamp",
		},
		"aux_usage_records": {
			"id", "purpose", "model", "provider_id", "thread_id",
			"input_tokens", "output_tokens", "cached_input_tokens",
			"cache_write_input_tokens", "reasoning_tokens", "timestamp",
		},
	}
	for table, want := range required {
		columns, ok, err := almaTableColumns(ctx, q, table)
		if err != nil {
			return almaSchema{}, err
		}
		if !ok {
			return almaSchema{}, &almaUnsupportedSchemaError{
				detail: "missing table " + table,
			}
		}
		for _, column := range want {
			if _, exists := columns[column]; !exists {
				return almaSchema{}, &almaUnsupportedSchemaError{
					detail: fmt.Sprintf("missing column %s.%s", table, column),
				}
			}
		}
	}
	_, hasWorkspaces, err := almaTableColumns(ctx, q, "workspaces")
	if err != nil {
		return almaSchema{}, err
	}
	_, hasTrash, err := almaTableColumns(ctx, q, "thread_trash")
	if err != nil {
		return almaSchema{}, err
	}
	return almaSchema{hasWorkspaces: hasWorkspaces, hasTrash: hasTrash}, nil
}

func almaTableColumns(
	ctx context.Context, q almaQueryer, table string,
) (map[string]struct{}, bool, error) {
	var exists int
	err := q.QueryRowContext(
		ctx,
		`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`,
		table,
	).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("inspecting Alma table %s: %w", table, err)
	}
	rows, err := q.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return nil, false, fmt.Errorf("reading Alma columns for %s: %w", table, err)
	}
	defer rows.Close()
	columns := make(map[string]struct{})
	for rows.Next() {
		var (
			cid       int
			name      string
			columnTyp string
			notNull   int
			defaultV  sql.NullString
			pk        int
		)
		if err := rows.Scan(&cid, &name, &columnTyp, &notNull, &defaultV, &pk); err != nil {
			return nil, false, fmt.Errorf("scanning Alma columns for %s: %w", table, err)
		}
		columns[name] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("reading Alma columns for %s: %w", table, err)
	}
	return columns, true, nil
}

func openAlmaDB(path string) (*sql.DB, error) {
	return OpenSQLiteReadOnly(path, liveStoreBusyTimeoutMS)
}

func almaLoadThread(
	ctx context.Context, q almaQueryer, schema almaSchema, threadID string,
) (*almaThreadData, bool, error) {
	var (
		data        almaThreadData
		isIncognito int64
		metadata    sql.NullString
		model       sql.NullString
		effort      sql.NullString
		workspaceID sql.NullString
	)
	err := q.QueryRowContext(ctx, `
		SELECT id, title, model, reasoning_effort, metadata,
		       created_at, updated_at, is_incognito, workspace_id
		FROM chat_threads
		WHERE id = ?`, threadID,
	).Scan(
		&data.Thread.ID,
		&data.Thread.Title,
		&model,
		&effort,
		&metadata,
		&data.Thread.CreatedRaw,
		&data.Thread.UpdatedRaw,
		&isIncognito,
		&workspaceID,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("loading Alma thread: %w", err)
	}
	data.Thread.Model = model.String
	data.Thread.ReasoningEffort = effort.String
	data.Thread.Metadata = metadata.String
	data.Thread.IsIncognito = isIncognito != 0
	data.Thread.WorkspaceID = workspaceID.String
	data.Thread.CreatedAt = parseTimestamp(data.Thread.CreatedRaw)
	data.Thread.UpdatedAt = parseTimestamp(data.Thread.UpdatedRaw)
	var threadMeta almaThreadMetadata
	if data.Thread.Metadata != "" && json.Unmarshal([]byte(data.Thread.Metadata), &threadMeta) == nil {
		data.Thread.ActivePath = threadMeta.ActivePath
	}

	if schema.hasWorkspaces && data.Thread.WorkspaceID != "" {
		var path, branch sql.NullString
		err := q.QueryRowContext(ctx, `
			SELECT path, worktree_branch
			FROM workspaces
			WHERE id = ?`, data.Thread.WorkspaceID,
		).Scan(&path, &branch)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, false, fmt.Errorf("loading Alma workspace: %w", err)
		}
		data.WorkspacePath = path.String
		data.WorkspaceBranch = branch.String
	}
	if schema.hasTrash {
		var trashed int
		err := q.QueryRowContext(
			ctx, `SELECT 1 FROM thread_trash WHERE thread_id = ?`, threadID,
		).Scan(&trashed)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, false, fmt.Errorf("loading Alma trash state: %w", err)
		}
		data.Trashed = err == nil
	}

	rows, err := q.QueryContext(ctx, `
		SELECT id, message, timestamp, metadata, parent_tool_call_id
		FROM chat_messages
		WHERE thread_id = ?`, threadID)
	if err != nil {
		return nil, false, fmt.Errorf("loading Alma messages: %w", err)
	}
	for rows.Next() {
		var (
			row    almaMessageRow
			meta   sql.NullString
			parent sql.NullString
		)
		if err := rows.Scan(
			&row.ID, &row.MessageJSON, &row.TimestampRaw, &meta, &parent,
		); err != nil {
			rows.Close()
			return nil, false, fmt.Errorf("scanning Alma message: %w", err)
		}
		row.Metadata = meta.String
		row.ParentToolCallID = parent.String
		row.Timestamp = parseTimestamp(row.TimestampRaw)
		var msgMeta almaMessageMetadata
		if row.Metadata != "" &&
			json.Unmarshal([]byte(row.Metadata), &msgMeta) == nil {
			row.SubagentTaskID = msgMeta.SubagentTaskID
			row.SubagentModel = msgMeta.SubagentModel
			row.SubagentEffort = msgMeta.SubagentEffort
			row.ContextInput = msgMeta.Usage.InputTokens
		}
		data.Messages = append(data.Messages, row)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, false, fmt.Errorf("reading Alma messages: %w", err)
	}
	_ = rows.Close()

	data.Usage, err = almaLoadUsageRows(ctx, q, "usage_records", true, threadID)
	if err != nil {
		return nil, false, err
	}
	data.AuxUsage, err = almaLoadUsageRows(ctx, q, "aux_usage_records", false, threadID)
	if err != nil {
		return nil, false, err
	}
	return &data, true, nil
}

func almaLoadUsageRows(
	ctx context.Context, q almaQueryer, table string, hasMessageID bool, threadID string,
) ([]almaUsageRow, error) {
	messageExpr := "''"
	if hasMessageID {
		messageExpr = "message_id"
	}
	rows, err := q.QueryContext(ctx, fmt.Sprintf(`
		SELECT id, %s, model, provider_id, input_tokens, output_tokens,
		       cached_input_tokens, cache_write_input_tokens,
		       reasoning_tokens, timestamp
		FROM %s
		WHERE thread_id = ?
		ORDER BY timestamp, id`, messageExpr, table), threadID)
	if err != nil {
		return nil, fmt.Errorf("loading Alma %s: %w", table, err)
	}
	defer rows.Close()
	var out []almaUsageRow
	for rows.Next() {
		var (
			row             almaUsageRow
			model, provider sql.NullString
		)
		if err := rows.Scan(
			&row.ID,
			&row.MessageID,
			&model,
			&provider,
			&row.InputTotal,
			&row.Output,
			&row.CacheRead,
			&row.CacheWrite,
			&row.Reasoning,
			&row.TimestampRaw,
		); err != nil {
			return nil, fmt.Errorf("scanning Alma %s: %w", table, err)
		}
		row.Model = model.String
		row.ProviderID = provider.String
		row.Timestamp = parseTimestamp(row.TimestampRaw)
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading Alma %s: %w", table, err)
	}
	return out, nil
}

func almaListThreadIDs(ctx context.Context, q almaQueryer) ([]string, error) {
	rows, err := q.QueryContext(ctx, `SELECT id FROM chat_threads ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("listing Alma threads: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scanning Alma thread ID: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading Alma thread IDs: %w", err)
	}
	return ids, nil
}

func parseAlmaMemberID(memberID string) (threadID, taskID string, ok bool) {
	threadID, taskID, hasSubagent := strings.Cut(memberID, almaSubagentMarker)
	if !IsValidSessionID(threadID) {
		return "", "", false
	}
	if !hasSubagent {
		return threadID, "", true
	}
	if !IsValidSessionID(taskID) {
		return "", "", false
	}
	return threadID, taskID, true
}

func almaMemberID(threadID, taskID string) string {
	if taskID == "" {
		return threadID
	}
	return threadID + almaSubagentMarker + taskID
}

func almaSessionID(threadID, taskID string) string {
	return almaIDPrefix + almaMemberID(threadID, taskID)
}

func parseAlmaVirtualPath(path string) (string, string, bool) {
	dbPath, memberID, ok := ParseVirtualSourcePathForBase(path, AlmaDBRelPath)
	if !ok {
		return "", "", false
	}
	if _, _, valid := parseAlmaMemberID(memberID); !valid {
		return "", "", false
	}
	return dbPath, memberID, true
}

func almaMessageSortLess(a, b almaMessageRow) bool {
	switch {
	case a.Timestamp.Equal(b.Timestamp):
		return a.ID < b.ID
	case a.Timestamp.IsZero():
		return false
	case b.Timestamp.IsZero():
		return true
	default:
		return a.Timestamp.Before(b.Timestamp)
	}
}

func almaSortMessages(rows []almaMessageRow) {
	sort.Slice(rows, func(i, j int) bool {
		return almaMessageSortLess(rows[i], rows[j])
	})
}

func almaSplitRows(data *almaThreadData) (
	mainRows []almaMessageRow, children map[string][]almaMessageRow,
) {
	allIDs := make(map[string]almaMessageRow, len(data.Messages))
	mainByID := make(map[string]almaMessageRow)
	children = make(map[string][]almaMessageRow)
	for _, row := range data.Messages {
		allIDs[row.ID] = row
		if row.SubagentTaskID == "" {
			mainByID[row.ID] = row
			mainRows = append(mainRows, row)
			continue
		}
		if !IsValidSessionID(row.SubagentTaskID) {
			continue
		}
		children[row.SubagentTaskID] = append(children[row.SubagentTaskID], row)
	}
	activeValid := len(data.Thread.ActivePath) > 0
	if activeValid {
		for _, id := range data.Thread.ActivePath {
			if _, ok := allIDs[id]; !ok {
				activeValid = false
				break
			}
		}
	}
	if activeValid {
		ordered := make([]almaMessageRow, 0, len(data.Thread.ActivePath))
		seen := make(map[string]struct{}, len(data.Thread.ActivePath))
		for _, id := range data.Thread.ActivePath {
			if _, duplicate := seen[id]; duplicate {
				continue
			}
			seen[id] = struct{}{}
			if row, ok := mainByID[id]; ok {
				ordered = append(ordered, row)
			}
		}
		mainRows = ordered
	} else {
		almaSortMessages(mainRows)
	}
	for taskID := range children {
		almaSortMessages(children[taskID])
	}
	return mainRows, children
}

func almaUsageAggregates(rows []almaUsageRow) map[string]*almaUsageAggregate {
	out := make(map[string]*almaUsageAggregate)
	for _, row := range rows {
		if row.MessageID == "" {
			continue
		}
		agg := out[row.MessageID]
		if agg == nil {
			agg = &almaUsageAggregate{Model: row.Model, ProviderID: row.ProviderID}
			out[row.MessageID] = agg
		}
		agg.Rows++
		agg.InputTotal += row.InputTotal
		agg.Output += row.Output
		agg.CacheRead += row.CacheRead
		agg.CacheWrite += row.CacheWrite
		agg.Reasoning += row.Reasoning
		if agg.Model == "" {
			agg.Model = row.Model
		}
		if agg.ProviderID == "" {
			agg.ProviderID = row.ProviderID
		}
		if agg.Timestamp.IsZero() && !row.Timestamp.IsZero() {
			agg.Timestamp = row.Timestamp
		}
	}
	return out
}

func applyAlmaUsage(
	msg *ParsedMessage,
	usage *almaUsageAggregate,
	contextInput int64,
	fallbackModel, effort string,
) {
	if msg.Role == RoleAssistant {
		msg.Model = fallbackModel
		msg.ReasoningEffort = effort
	}
	if usage == nil || usage.Rows == 0 {
		return
	}
	input := uncachedInput(
		int(usage.InputTotal), int(usage.CacheRead), int(usage.CacheWrite),
	)
	msg.TokenUsage = jsontext.Value(fmt.Sprintf(
		`{"input_tokens":%d,"output_tokens":%d,"reasoning_tokens":%d,"cache_read_input_tokens":%d,"cache_creation_input_tokens":%d}`,
		input,
		usage.Output,
		usage.Reasoning,
		usage.CacheRead,
		usage.CacheWrite,
	))
	contextTokens := usage.InputTotal
	if contextInput > 0 {
		// usage_records sums every model call made while producing the
		// message; metadata.usage keeps the last call's context size.
		contextTokens = contextInput
	}
	msg.ContextTokens = int(contextTokens)
	msg.OutputTokens = int(usage.Output)
	msg.HasContextTokens = contextTokens > 0 ||
		usage.CacheRead > 0 || usage.CacheWrite > 0
	msg.HasOutputTokens = true
	msg.tokenPresenceKnown = true
	if usage.Model != "" {
		msg.Model = usage.Model
	}
	if usage.ProviderID != "" {
		msg.ProviderID = usage.ProviderID
	}
	if msg.ReasoningEffort == "" && effort != "" {
		msg.ReasoningEffort = effort
	}
}

func almaDecodeRow(
	row almaMessageRow,
	usage *almaUsageAggregate,
	thread *almaThreadData,
) almaDecodedRow {
	var stored almaStoredMessage
	if err := json.Unmarshal([]byte(row.MessageJSON), &stored); err != nil {
		return almaDecodedRow{}
	}
	var role RoleType
	switch stored.Role {
	case "user":
		role = RoleUser
	case "assistant":
		role = RoleAssistant
	default:
		return almaDecodedRow{}
	}
	var (
		textParts     []string
		thinkingParts []string
		toolCalls     []ParsedToolCall
		taskCalls     []almaTaskCallRef
	)
	model := thread.Thread.Model
	effort := thread.Thread.ReasoningEffort
	if row.SubagentTaskID != "" {
		if row.SubagentModel != "" {
			model = row.SubagentModel
		}
		if row.SubagentEffort != "" {
			effort = row.SubagentEffort
		}
	}
	for _, part := range stored.Parts {
		switch {
		case part.Type == "text":
			if part.Text != "" {
				textParts = append(textParts, part.Text)
			}
		case part.Type == "reasoning":
			if part.Text != "" {
				thinkingParts = append(thinkingParts, part.Text)
			}
		case strings.HasPrefix(part.Type, "tool-") || part.Type == "dynamic-tool":
			call, task, ok := almaToolCall(part, row, len(toolCalls))
			if !ok {
				continue
			}
			toolCalls = append(toolCalls, call)
			if task != nil {
				task.MessageIndex = -1
				task.CallIndex = len(toolCalls) - 1
				task.MessageID = row.ID
				task.ToolCallID = call.ToolUseID
				task.Timestamp = almaPartTimestamp(part, row.Timestamp)
				taskCalls = append(taskCalls, *task)
			}
		}
	}
	content := strings.Join(textParts, "\n")
	thinking := strings.Join(thinkingParts, "\n")
	msg := ParsedMessage{
		Role:          role,
		Content:       content,
		ContentLength: len(content),
		ThinkingText:  thinking,
		HasThinking:   thinking != "",
		HasToolUse:    len(toolCalls) > 0,
		ToolCalls:     toolCalls,
		Timestamp:     row.Timestamp,
		SourceUUID:    row.ID,
	}
	applyAlmaUsage(&msg, usage, row.ContextInput, model, effort)
	if msg.Content == "" && msg.ThinkingText == "" &&
		len(msg.ToolCalls) == 0 && msg.TokenUsage != nil {
		hidden, ok := usageOnlyMessage(msg)
		if !ok {
			return almaDecodedRow{}
		}
		msg = hidden
	}
	if msg.Content == "" && msg.ThinkingText == "" &&
		len(msg.ToolCalls) == 0 && len(msg.TokenUsage) == 0 {
		return almaDecodedRow{}
	}
	return almaDecodedRow{Row: row, Message: msg, TaskCalls: taskCalls}
}

func almaToolCall(
	part almaStoredPart, row almaMessageRow, callIndex int,
) (ParsedToolCall, *almaTaskCallRef, bool) {
	name, category := almaToolIdentity(part)
	if name == "" {
		name = "tool"
	}
	if category == "Other" {
		if command := gjson.GetBytes([]byte(part.Input), "command"); command.Exists() &&
			command.String() != "" {
			name = "Bash"
			category = "Bash"
		}
	}
	id := strings.TrimSpace(part.ToolCallID)
	if id == "" {
		id = fmt.Sprintf("%s:%d", row.ID, callIndex)
	}
	call := ParsedToolCall{
		ToolUseID: id,
		ToolName:  name,
		Category:  category,
		InputJSON: almaNormalizedJSON(part.Input),
	}
	switch part.State {
	case "output-available", "output-error":
		content := almaToolOutputText(part.Output)
		status := "completed"
		if part.State == "output-error" {
			status = "errored"
			if strings.TrimSpace(part.ErrorText) != "" {
				content = part.ErrorText
			}
		}
		timestamp := almaPartTimestamp(part, row.Timestamp)
		if timestamp.IsZero() {
			timestamp = row.Timestamp
		}
		call.ResultEvents = []ParsedToolResultEvent{{
			ToolUseID: id,
			Source:    "tool_result",
			Status:    status,
			Content:   content,
			Timestamp: timestamp,
		}}
	}
	var task *almaTaskCallRef
	if almaIsTaskPart(part, category) {
		task = &almaTaskCallRef{
			TaskID:      almaTaskID(part),
			Description: gjson.GetBytes([]byte(part.Input), "description").String(),
			Prompt:      gjson.GetBytes([]byte(part.Input), "prompt").String(),
			Handoff:     gjson.GetBytes([]byte(part.Input), "handoff").String(),
		}
	}
	return call, task, true
}

func almaIsTaskPart(part almaStoredPart, category string) bool {
	if part.Type == "tool-TaskOutput" ||
		strings.HasPrefix(part.Type, "tool-TaskOutput") {
		return false
	}
	if part.Type == "tool-Task" || category == "Task" {
		return true
	}
	return false
}

func almaTaskID(part almaStoredPart) string {
	for _, path := range []string{"taskId", "task_id"} {
		if value := gjson.GetBytes([]byte(part.Output), path); value.Exists() &&
			value.String() != "" {
			return value.String()
		}
	}
	if value := gjson.GetBytes([]byte(part.Input), "task_id"); value.Exists() {
		return value.String()
	}
	return ""
}

func almaToolIdentity(part almaStoredPart) (string, string) {
	raw := strings.TrimSpace(part.ToolName)
	if raw == "" {
		raw = strings.TrimPrefix(part.Type, "tool-")
	}
	raw = strings.TrimSpace(strings.TrimPrefix(raw, "tool-"))
	if raw == "" {
		return "", "Other"
	}
	token := almaFirstToken(raw)
	clean := strings.Trim(token, `"'`)
	if clean != "" && NormalizeToolCategory(clean) != "Other" {
		return clean, NormalizeToolCategory(clean)
	}
	return raw, NormalizeToolCategory(raw)
}

func almaFirstToken(value string) string {
	fields := strings.Fields(value)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

func almaNormalizedJSON(raw jsontext.Value) string {
	value := strings.TrimSpace(string(raw))
	if value == "" || value == "null" {
		return ""
	}
	return value
}

func almaToolOutputText(raw jsontext.Value) string {
	value := strings.TrimSpace(string(raw))
	if value == "" || value == "null" {
		return ""
	}
	if strings.HasPrefix(value, `"`) {
		var text string
		if json.Unmarshal(raw, &text) == nil {
			return text
		}
	}
	return value
}

func almaPartTimestamp(part almaStoredPart, fallback time.Time) time.Time {
	if part.ExecutionStartedAt <= 0 {
		return fallback
	}
	ts := time.UnixMilli(part.ExecutionStartedAt).UTC()
	if part.ExecutionDurationMs > 0 {
		ts = ts.Add(time.Duration(part.ExecutionDurationMs) * time.Millisecond)
	}
	return ts
}

func almaSelectedMainRows(data *almaThreadData) (
	mainRows []almaMessageRow, children map[string][]almaMessageRow,
) {
	return almaSplitRows(data)
}

func almaTaskInvocations(
	main []almaDecodedRow, children map[string][]almaMessageRow,
) (map[string]almaTaskInvocation, map[string]string) {
	taskIDByCall := make(map[string]string)
	callRefs := make([]almaTaskCallRef, 0)
	for i := range main {
		for _, ref := range main[i].TaskCalls {
			ref.MessageIndex = i
			callRefs = append(callRefs, ref)
			if ref.TaskID != "" {
				taskIDByCall[ref.ToolCallID] = ref.TaskID
			}
		}
	}
	for taskID, rows := range children {
		for _, row := range rows {
			if row.ParentToolCallID != "" {
				taskIDByCall[row.ParentToolCallID] = taskID
			}
		}
	}
	invocations := make(map[string]almaTaskInvocation, len(children))
	for taskID := range children {
		var best *almaTaskCallRef
		for i := range callRefs {
			ref := &callRefs[i]
			if taskIDByCall[ref.ToolCallID] != taskID {
				continue
			}
			if best == nil || ref.Timestamp.Before(best.Timestamp) {
				best = ref
			}
		}
		if best == nil {
			invocations[taskID] = almaTaskInvocation{TaskID: taskID}
			continue
		}
		invocations[taskID] = almaTaskInvocation{
			TaskID:      taskID,
			Description: best.Description,
			Prompt:      best.Prompt,
			Handoff:     best.Handoff,
			Timestamp:   best.Timestamp,
		}
	}
	return invocations, taskIDByCall
}

func almaBuildThreadResults(
	ctx context.Context,
	dbPath string,
	data *almaThreadData,
	dbInfo os.FileInfo,
	machine string,
) []ParseResult {
	if data.Thread.IsIncognito || data.Trashed {
		return nil
	}
	mainRows, children := almaSelectedMainRows(data)
	usage := almaUsageAggregates(data.Usage)
	usedUsage := make(map[string]struct{}, len(usage))
	mainDecoded := make([]almaDecodedRow, 0, len(mainRows))
	for _, row := range mainRows {
		var agg *almaUsageAggregate
		if value, ok := usage[row.ID]; ok {
			agg = value
			usedUsage[row.ID] = struct{}{}
		}
		decoded := almaDecodeRow(row, agg, data)
		if decoded.Message.SourceUUID != "" {
			mainDecoded = append(mainDecoded, decoded)
		}
	}
	invocations, taskByCall := almaTaskInvocations(mainDecoded, children)
	for i := range mainDecoded {
		for _, ref := range mainDecoded[i].TaskCalls {
			taskID := taskByCall[ref.ToolCallID]
			if _, ok := invocations[taskID]; ok && ref.CallIndex >= 0 {
				mainDecoded[i].Message.ToolCalls[ref.CallIndex].SubagentSessionID =
					almaSessionID(data.Thread.ID, taskID)
			}
		}
	}
	mainMessages := make([]ParsedMessage, 0, len(mainDecoded)+len(children))
	for _, decoded := range mainDecoded {
		mainMessages = append(mainMessages, decoded.Message)
	}
	for _, rows := range children {
		for _, row := range rows {
			usedUsage[row.ID] = struct{}{}
		}
	}
	var orphanUsage []ParsedMessage
	for messageID, agg := range usage {
		if _, ok := usedUsage[messageID]; ok {
			continue
		}
		hidden := ParsedMessage{
			Role:       RoleAssistant,
			SourceUUID: "usage:" + messageID,
			Timestamp:  agg.Timestamp,
		}
		applyAlmaUsage(
			&hidden, agg, 0, data.Thread.Model, data.Thread.ReasoningEffort,
		)
		if only, ok := usageOnlyMessage(hidden); ok {
			orphanUsage = append(orphanUsage, only)
		}
	}
	almaSortParsedMessagesByTimestamp(orphanUsage)
	mainMessages = append(mainMessages, orphanUsage...)
	for i := range mainMessages {
		mainMessages[i].Ordinal = i
	}

	auxEvents := make([]ParsedUsageEvent, 0, len(data.AuxUsage))
	for _, row := range data.AuxUsage {
		input := uncachedInput(
			int(row.InputTotal), int(row.CacheRead), int(row.CacheWrite),
		)
		model := row.Model
		if model == "" {
			model = data.Thread.Model
		}
		auxEvents = append(auxEvents, ParsedUsageEvent{
			SessionID:                almaSessionID(data.Thread.ID, ""),
			Source:                   "aux_usage",
			Model:                    model,
			ProviderID:               row.ProviderID,
			InputTokens:              input,
			OutputTokens:             int(row.Output),
			CacheCreationInputTokens: int(row.CacheWrite),
			CacheReadInputTokens:     int(row.CacheRead),
			ReasoningTokens:          int(row.Reasoning),
			OccurredAt:               timeString(row.Timestamp, data.Thread.UpdatedAt),
			DedupKey:                 "aux:" + row.ID,
		})
	}

	var results []ParseResult
	if len(mainMessages) > 0 || len(auxEvents) > 0 || len(children) > 0 {
		mainResult := almaMakeSession(
			ctx, dbPath, data, "", mainMessages, auxEvents, dbInfo, machine,
		)
		results = append(results, ParseResult{
			Session:  mainResult,
			Messages: mainMessages,
		})
	}
	taskIDs := make([]string, 0, len(children))
	for taskID := range children {
		taskIDs = append(taskIDs, taskID)
	}
	sort.Strings(taskIDs)
	for _, taskID := range taskIDs {
		rows := children[taskID]
		childMessages := make([]ParsedMessage, 0, len(rows)+1)
		invocation := invocations[taskID]
		prompt := strings.TrimSpace(invocation.Prompt)
		if prompt == "" {
			prompt = strings.TrimSpace(invocation.Handoff)
		}
		if prompt != "" {
			promptTimestamp := invocation.Timestamp
			if promptTimestamp.IsZero() && len(rows) > 0 {
				promptTimestamp = rows[0].Timestamp
			}
			childMessages = append(childMessages, ParsedMessage{
				Role:          RoleUser,
				Content:       prompt,
				ContentLength: len(prompt),
				Timestamp:     promptTimestamp,
				SourceUUID:    "task:" + taskID + ":prompt",
			})
		}
		for _, row := range rows {
			var agg *almaUsageAggregate
			if value, ok := usage[row.ID]; ok {
				agg = value
				usedUsage[row.ID] = struct{}{}
			}
			decoded := almaDecodeRow(row, agg, data)
			if decoded.Message.SourceUUID != "" {
				childMessages = append(childMessages, decoded.Message)
			}
		}
		almaSortParsedMessagesByTimestamp(childMessages)
		for i := range childMessages {
			childMessages[i].Ordinal = i
		}
		if len(childMessages) == 0 {
			continue
		}
		childResult := almaMakeSession(
			ctx, dbPath, data, taskID, childMessages, nil, dbInfo, machine,
		)
		if invocation.Description != "" {
			childResult.SessionName = invocation.Description
			childResult.SessionNamePresent = true
		}
		results = append(results, ParseResult{
			Session:  childResult,
			Messages: childMessages,
		})
	}
	return results
}

func almaSortParsedMessagesByTimestamp(messages []ParsedMessage) {
	sort.SliceStable(messages, func(i, j int) bool {
		a, b := messages[i].Timestamp, messages[j].Timestamp
		switch {
		case a.Equal(b):
			return messages[i].SourceUUID < messages[j].SourceUUID
		case a.IsZero():
			return false
		case b.IsZero():
			return true
		default:
			return a.Before(b)
		}
	})
}

func almaMakeSession(
	ctx context.Context,
	dbPath string,
	data *almaThreadData,
	taskID string,
	messages []ParsedMessage,
	auxEvents []ParsedUsageEvent,
	dbInfo os.FileInfo,
	machine string,
) ParsedSession {
	startedAt := time.Time{}
	endedAt := time.Time{}
	for _, msg := range messages {
		if msg.Timestamp.IsZero() {
			continue
		}
		if startedAt.IsZero() || msg.Timestamp.Before(startedAt) {
			startedAt = msg.Timestamp
		}
		if endedAt.IsZero() || msg.Timestamp.After(endedAt) {
			endedAt = msg.Timestamp
		}
	}
	if startedAt.IsZero() {
		startedAt = data.Thread.CreatedAt
	}
	if endedAt.IsZero() {
		endedAt = data.Thread.UpdatedAt
	}
	session := ParsedSession{
		ID:        almaSessionID(data.Thread.ID, taskID),
		Agent:     AgentAlma,
		Machine:   machine,
		Cwd:       data.WorkspacePath,
		GitBranch: data.WorkspaceBranch,
		Project: ExtractProjectFromCwdWithBranchContext(
			ctx, data.WorkspacePath, data.WorkspaceBranch,
		),
		SessionName:        data.Thread.Title,
		SessionNamePresent: true,
		StartedAt:          startedAt,
		EndedAt:            endedAt,
		MessageCount:       len(messages),
		UsageEvents:        auxEvents,
	}
	for _, msg := range messages {
		if msg.Role == RoleUser {
			session.UserMessageCount++
			if session.FirstMessage == "" && msg.Content != "" &&
				!strings.HasPrefix(msg.SourceUUID, "usage:") {
				session.FirstMessage = truncate(
					strings.ReplaceAll(msg.Content, "\n", " "), 300,
				)
			}
		}
	}
	if taskID != "" {
		session.ParentSessionID = almaSessionID(data.Thread.ID, "")
		session.RelationshipType = RelSubagent
		session.SessionName = ""
		session.SessionNamePresent = false
	}
	session.File = FileInfo{
		Path:  VirtualSourcePath(dbPath, almaMemberID(data.Thread.ID, taskID)),
		Size:  dbInfo.Size(),
		Mtime: endedAt.UnixNano(),
		Hash:  almaMemberFingerprintHash(data, taskID),
	}
	accumulateMessageTokenUsage(&session, messages)
	return session
}

func almaCheapToken(data *almaThreadData) string {
	return strconv.FormatInt(data.Thread.UpdatedAt.UnixMilli(), 10)
}

func almaMemberFingerprintHash(data *almaThreadData, taskID string) string {
	digest := almaMemberDigest(data, taskID)
	return "alma1:" + almaCheapToken(data) + ":" + digest
}

func almaMemberDigest(data *almaThreadData, taskID string) string {
	h := sha256.New()
	writeAlmaField(h, "version", "alma1")
	writeAlmaField(h, "thread_id", data.Thread.ID)
	writeAlmaField(h, "title", data.Thread.Title)
	writeAlmaField(h, "model", data.Thread.Model)
	writeAlmaField(h, "reasoning_effort", data.Thread.ReasoningEffort)
	writeAlmaField(h, "metadata", data.Thread.Metadata)
	writeAlmaField(h, "created_at", data.Thread.CreatedRaw)
	writeAlmaField(h, "updated_at", data.Thread.UpdatedRaw)
	writeAlmaField(h, "is_incognito", strconv.FormatBool(data.Thread.IsIncognito))
	writeAlmaField(h, "workspace_id", data.Thread.WorkspaceID)
	writeAlmaField(h, "workspace_path", data.WorkspacePath)
	writeAlmaField(h, "workspace_branch", data.WorkspaceBranch)
	writeAlmaField(h, "trashed", strconv.FormatBool(data.Trashed))
	writeAlmaField(h, "task_id", taskID)

	mainRows, children := almaSelectedMainRows(data)
	for _, row := range mainRows {
		writeAlmaMessageDigest(h, row)
	}
	if taskID != "" {
		for _, row := range children[taskID] {
			writeAlmaMessageDigest(h, row)
		}
	}
	if taskID == "" {
		// The main session links each Task call to its subagent session, so
		// adding or removing a child (or moving its parent link) must change
		// the main member's fingerprint even when its own rows are unchanged.
		taskIDs := make([]string, 0, len(children))
		for childTaskID := range children {
			taskIDs = append(taskIDs, childTaskID)
		}
		sort.Strings(taskIDs)
		for _, childTaskID := range taskIDs {
			writeAlmaField(h, "child_task_id", childTaskID)
			seenParents := make(map[string]struct{})
			for _, row := range children[childTaskID] {
				if row.ParentToolCallID == "" {
					continue
				}
				if _, ok := seenParents[row.ParentToolCallID]; ok {
					continue
				}
				seenParents[row.ParentToolCallID] = struct{}{}
				writeAlmaField(h, "child_parent_tool_call_id", row.ParentToolCallID)
			}
		}
		for _, row := range data.Usage {
			writeAlmaUsageDigest(h, row)
		}
		for _, row := range data.AuxUsage {
			writeAlmaUsageDigest(h, row)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func writeAlmaMessageDigest(h hash.Hash, row almaMessageRow) {
	writeAlmaField(h, "message_id", row.ID)
	writeAlmaField(h, "message", row.MessageJSON)
	writeAlmaField(h, "message_metadata", row.Metadata)
	writeAlmaField(h, "message_timestamp", row.TimestampRaw)
	writeAlmaField(h, "parent_tool_call_id", row.ParentToolCallID)
}

func writeAlmaUsageDigest(h hash.Hash, row almaUsageRow) {
	writeAlmaField(h, "usage_id", row.ID)
	writeAlmaField(h, "usage_message_id", row.MessageID)
	writeAlmaField(h, "usage_model", row.Model)
	writeAlmaField(h, "usage_provider_id", row.ProviderID)
	writeAlmaField(h, "usage_input", strconv.FormatInt(row.InputTotal, 10))
	writeAlmaField(h, "usage_output", strconv.FormatInt(row.Output, 10))
	writeAlmaField(h, "usage_cache_read", strconv.FormatInt(row.CacheRead, 10))
	writeAlmaField(h, "usage_cache_write", strconv.FormatInt(row.CacheWrite, 10))
	writeAlmaField(h, "usage_reasoning", strconv.FormatInt(row.Reasoning, 10))
	writeAlmaField(h, "usage_timestamp", row.TimestampRaw)
}

func writeAlmaField(h hash.Hash, name, value string) {
	_, _ = fmt.Fprintf(h, "%d:%s=%d:%s\n", len(name), name, len(value), value)
}

func almaStoredToken(fileHash string) (string, bool) {
	parts := strings.Split(fileHash, ":")
	if len(parts) != 3 || parts[0] != "alma1" || parts[2] == "" {
		return "", false
	}
	return parts[2], true
}

func almaMemberExists(
	ctx context.Context, dbPath, memberID string,
) (bool, error) {
	threadID, taskID, ok := parseAlmaMemberID(memberID)
	if !ok {
		return false, nil
	}
	conn, err := openAlmaDB(dbPath)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	schema, err := inspectAlmaSchema(ctx, conn)
	if err != nil {
		return false, err
	}
	data, found, err := almaLoadThread(ctx, conn, schema, threadID)
	if err != nil || !found || data.Thread.IsIncognito || data.Trashed {
		return false, err
	}
	return almaDataHasMember(data, taskID), nil
}

func almaDataHasMember(data *almaThreadData, taskID string) bool {
	main, children := almaSelectedMainRows(data)
	if taskID != "" {
		return len(children[taskID]) > 0
	}
	if len(main) > 0 || len(data.AuxUsage) > 0 || len(children) > 0 {
		return true
	}
	for _, aggregate := range almaUsageAggregates(data.Usage) {
		if aggregate.InputTotal > 0 || aggregate.Output > 0 ||
			aggregate.CacheRead > 0 || aggregate.CacheWrite > 0 {
			return true
		}
	}
	return false
}

func almaMemberIDsForData(data *almaThreadData) []string {
	if data.Thread.IsIncognito || data.Trashed {
		return nil
	}
	main, children := almaSelectedMainRows(data)
	var ids []string
	if len(main) > 0 || len(data.AuxUsage) > 0 || len(children) > 0 ||
		almaDataHasMember(data, "") {
		ids = append(ids, almaMemberID(data.Thread.ID, ""))
	}
	taskIDs := make([]string, 0, len(children))
	for taskID := range children {
		taskIDs = append(taskIDs, taskID)
	}
	sort.Strings(taskIDs)
	for _, taskID := range taskIDs {
		ids = append(ids, almaMemberID(data.Thread.ID, taskID))
	}
	return ids
}

func almaContainerStateHash(ctx context.Context, dbPath string) (string, error) {
	state, ok := StatSQLiteContainerState(dbPath)
	if ok {
		data, err := json.Marshal(state)
		if err != nil {
			return "", err
		}
		sum := sha256.Sum256(data)
		return hex.EncodeToString(sum[:]), nil
	}
	return hashJSONLSourceFileContext(ctx, dbPath)
}

func almaDiscoverContainers(root string) []string {
	if root == "" {
		return nil
	}
	path := filepath.Join(root, AlmaDBRelPath)
	if !IsRegularFile(path) {
		return nil
	}
	return []string{path}
}
