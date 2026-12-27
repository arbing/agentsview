// ABOUTME: Parser for Octop (https://github.com/TencentCloud/Octop), reading its
// ABOUTME: shared octop.db SQLite store (threads + thread_messages).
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
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"
)

const (
	// OctopDBRelPath is Octop's shared SQLite database relative to OCTOP_HOME.
	OctopDBRelPath = "octop.db"

	octopIDPrefix = "octop:"
)

type octopUnsupportedSchemaError struct {
	detail string
}

func (e *octopUnsupportedSchemaError) Error() string {
	return "unsupported Octop database schema: " + e.detail
}

type octopThreadRow struct {
	ID          string
	Title       string
	ModelRef    string
	AgentID     string
	ChannelType string
	CreatedRaw  string
	UpdatedRaw  string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type octopMessageRow struct {
	Seq         int64
	ID          string
	Role        string
	MessageJSON string
	CreatedRaw  string
	Timestamp   time.Time
}

type octopThreadData struct {
	Thread   octopThreadRow
	Messages []octopMessageRow
}

type octopUsageMetadata struct {
	InputTokens       int64 `json:"input_tokens"`
	OutputTokens      int64 `json:"output_tokens"`
	InputTokenDetails *struct {
		CacheRead     *int64 `json:"cache_read"`
		CacheCreation *int64 `json:"cache_creation"`
	} `json:"input_token_details"`
	OutputTokenDetails *struct {
		Reasoning *int64 `json:"reasoning"`
	} `json:"output_token_details"`
}

type octopContextUsage struct {
	CacheReadTokens  *int64 `json:"cache_read_tokens"`
	CacheWriteTokens *int64 `json:"cache_write_tokens"`
	ReasoningTokens  *int64 `json:"reasoning_tokens"`
}

func octopTimestamp(raw string) time.Time {
	if raw == "" {
		return time.Time{}
	}
	if f, err := strconv.ParseFloat(raw, 64); err == nil && f > 0 {
		sec := int64(f)
		nsec := int64((f - float64(sec)) * 1e9)
		return time.Unix(sec, nsec).UTC()
	}
	return parseTimestamp(raw)
}

func openOctopDB(path string) (*sql.DB, error) {
	return OpenSQLiteReadOnly(path, liveStoreBusyTimeoutMS)
}

type octopQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func octopTableColumns(
	ctx context.Context, q octopQueryer, table string,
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
		return nil, false, fmt.Errorf("inspecting Octop table %s: %w", table, err)
	}
	rows, err := q.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return nil, false, fmt.Errorf("reading Octop columns for %s: %w", table, err)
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
			return nil, false, fmt.Errorf("scanning Octop columns for %s: %w", table, err)
		}
		columns[name] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("reading Octop columns for %s: %w", table, err)
	}
	return columns, true, nil
}

func inspectOctopSchema(ctx context.Context, q octopQueryer) error {
	required := map[string][]string{
		"threads": {
			"thread_id", "title", "model_ref", "agent_id", "channel_type",
			"created_at", "last_active",
		},
		"thread_messages": {
			"thread_id", "seq", "role", "message_json", "created_at",
		},
	}
	for table, want := range required {
		columns, ok, err := octopTableColumns(ctx, q, table)
		if err != nil {
			return err
		}
		if !ok {
			return &octopUnsupportedSchemaError{detail: "missing table " + table}
		}
		for _, col := range want {
			if _, exists := columns[col]; !exists {
				return &octopUnsupportedSchemaError{
					detail: fmt.Sprintf("missing column %s.%s", table, col),
				}
			}
		}
	}
	return nil
}

func octopMemberIDValid(memberID string) bool {
	memberID = strings.TrimSpace(memberID)
	return memberID != "" && !strings.ContainsAny(memberID, "#\x00") &&
		IsValidSessionID(memberID)
}

func octopParseMemberID(memberID string) (string, bool) {
	memberID = strings.TrimSpace(memberID)
	if !octopMemberIDValid(memberID) {
		return "", false
	}
	return memberID, true
}

func octopSessionID(memberID string) string {
	return octopIDPrefix + memberID
}

func parseOctopVirtualPath(path string) (string, string, bool) {
	dbPath, memberID, ok := ParseVirtualSourcePathForBase(path, OctopDBRelPath)
	if !ok {
		return "", "", false
	}
	if _, valid := octopParseMemberID(memberID); !valid {
		return "", "", false
	}
	return dbPath, memberID, true
}

func octopListThreadIDs(ctx context.Context, q octopQueryer) ([]string, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT t.thread_id
		FROM threads t
		WHERE EXISTS (
			SELECT 1 FROM thread_messages m WHERE m.thread_id = t.thread_id
		)
		ORDER BY t.thread_id`)
	if err != nil {
		return nil, fmt.Errorf("listing Octop threads: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		if _, ok := octopParseMemberID(id); ok {
			ids = append(ids, id)
		}
	}
	return ids, rows.Err()
}

func octopLoadThread(
	ctx context.Context, q octopQueryer, threadID string,
) (*octopThreadData, bool, error) {
	var (
		data     octopThreadData
		title    sql.NullString
		modelRef sql.NullString
		agentID  string
		channel  string
		created  float64
		updated  float64
	)
	err := q.QueryRowContext(ctx, `
		SELECT t.thread_id, t.title, t.model_ref, t.agent_id, t.channel_type,
		       t.created_at, t.last_active
		FROM threads t
		WHERE t.thread_id = ?`, threadID,
	).Scan(&data.Thread.ID, &title, &modelRef, &agentID, &channel,
		&created, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("loading Octop thread: %w", err)
	}
	data.Thread.Title = title.String
	data.Thread.ModelRef = modelRef.String
	data.Thread.AgentID = agentID
	data.Thread.ChannelType = channel
	createdRaw := strconv.FormatFloat(created, 'f', -1, 64)
	updatedRaw := strconv.FormatFloat(updated, 'f', -1, 64)
	data.Thread.CreatedRaw = createdRaw
	data.Thread.UpdatedRaw = updatedRaw
	data.Thread.CreatedAt = octopTimestamp(createdRaw)
	data.Thread.UpdatedAt = octopTimestamp(updatedRaw)

	rows, err := q.QueryContext(ctx, `
		SELECT seq, COALESCE(message_id, ''), role, message_json, created_at
		FROM thread_messages
		WHERE thread_id = ?
		ORDER BY seq ASC, id ASC`, threadID)
	if err != nil {
		return nil, false, fmt.Errorf("loading Octop messages: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			row octopMessageRow
			ts  float64
		)
		if err := rows.Scan(&row.Seq, &row.ID, &row.Role, &row.MessageJSON, &ts); err != nil {
			return nil, false, err
		}
		row.CreatedRaw = strconv.FormatFloat(ts, 'f', -1, 64)
		row.Timestamp = octopTimestamp(row.CreatedRaw)
		data.Messages = append(data.Messages, row)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return &data, true, nil
}

// octopContentText extracts display text from a LangChain content value that
// is either a plain string or a list of typed blocks.
func octopContentText(ctx context.Context, raw jsontext.Value) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	if strings.HasPrefix(trimmed, `"`) {
		var s string
		if err := json.Unmarshal([]byte(trimmed), &s); err == nil {
			return s
		}
	}
	if strings.HasPrefix(trimmed, "[") {
		text, _, _, _, _, _, _ := ExtractTextContent(
			ctx, gjson.Parse(trimmed),
		)
		return text
	}
	return trimmed
}

func octopUsageNumbers(u *octopUsageMetadata, contextRaw jsontext.Value) (
	input, output, cacheRead, cacheWrite, reasoning int,
) {
	if u == nil {
		return 0, 0, 0, 0, 0
	}
	input = int(u.InputTokens)
	output = int(u.OutputTokens)
	if u.InputTokenDetails != nil {
		if u.InputTokenDetails.CacheRead != nil {
			cacheRead = int(*u.InputTokenDetails.CacheRead)
		}
		if u.InputTokenDetails.CacheCreation != nil {
			cacheWrite = int(*u.InputTokenDetails.CacheCreation)
		}
	}
	if u.OutputTokenDetails != nil && u.OutputTokenDetails.Reasoning != nil {
		reasoning = int(*u.OutputTokenDetails.Reasoning)
	}
	if contextRaw != nil {
		var cu octopContextUsage
		if json.Unmarshal([]byte(contextRaw), &cu) == nil {
			if cacheRead == 0 && cu.CacheReadTokens != nil {
				cacheRead = int(*cu.CacheReadTokens)
			}
			if cacheWrite == 0 && cu.CacheWriteTokens != nil {
				cacheWrite = int(*cu.CacheWriteTokens)
			}
			if reasoning == 0 && cu.ReasoningTokens != nil {
				reasoning = int(*cu.ReasoningTokens)
			}
		}
	}
	return input, output, cacheRead, cacheWrite, reasoning
}

func octopApplyUsage(
	msg *ParsedMessage, u *octopUsageMetadata, contextRaw jsontext.Value,
) {
	if u == nil {
		return
	}
	inputTotal, output, cacheRead, cacheWrite, reasoning :=
		octopUsageNumbers(u, contextRaw)
	uncached := uncachedInput(inputTotal, cacheRead, cacheWrite)
	msg.TokenUsage = jsontext.Value(fmt.Sprintf(
		`{"input_tokens":%d,"output_tokens":%d,"reasoning_tokens":%d,"cache_read_input_tokens":%d,"cache_creation_input_tokens":%d}`,
		uncached, output, reasoning, cacheRead, cacheWrite,
	))
	msg.ContextTokens = inputTotal
	msg.OutputTokens = output
	msg.HasContextTokens = inputTotal > 0 || cacheRead > 0 || cacheWrite > 0
	msg.HasOutputTokens = true
	msg.tokenPresenceKnown = true
}

func octopStripModelPrefix(ref string) string {
	if ref == "" {
		return ""
	}
	if idx := strings.Index(ref, "/"); idx >= 0 && idx+1 < len(ref) {
		return ref[idx+1:]
	}
	return ref
}

// octopDecodeRow decodes one thread_messages row. Tool rows are resolved by the
// caller against previously emitted tool calls and return handled=false when
// attached as a result event.
func octopDecodeRow(
	ctx context.Context, row octopMessageRow, fallbackModel string,
) (msg ParsedMessage, handled bool) {
	var wrap struct {
		Data struct {
			Type             string         `json:"type"`
			Content          jsontext.Value `json:"content"`
			Name             string         `json:"name"`
			ToolCallID       string         `json:"tool_call_id"`
			Status           string         `json:"status"`
			ReasoningContent string         `json:"reasoning_content"`
			AdditionalKwArgs struct {
				ReasoningContent string `json:"reasoning_content"`
			} `json:"additional_kwargs"`
			ContextUsage jsontext.Value `json:"context_usage"`
			ToolCalls    []struct {
				Name string         `json:"name"`
				Args jsontext.Value `json:"args"`
				ID   string         `json:"id"`
			} `json:"tool_calls"`
			UsageMetadata    *octopUsageMetadata `json:"usage_metadata"`
			ResponseMetadata struct {
				ModelName string `json:"model_name"`
			} `json:"response_metadata"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(row.MessageJSON), &wrap); err != nil {
		return ParsedMessage{}, false
	}
	d := wrap.Data
	kind := d.Type
	if kind == "" {
		kind = row.Role
	}
	ts := row.Timestamp
	sourceUUID := row.ID
	if sourceUUID == "" {
		sourceUUID = fmt.Sprintf("%d", row.Seq)
	}

	switch kind {
	case "human", "user":
		content := octopContentText(ctx, d.Content)
		if content == "" {
			return ParsedMessage{}, false
		}
		return ParsedMessage{
			Role:          RoleUser,
			Content:       content,
			ContentLength: len(content),
			Timestamp:     ts,
			SourceUUID:    sourceUUID,
		}, true
	case "ai", "assistant":
		content := octopContentText(ctx, d.Content)
		thinking := d.ReasoningContent
		if thinking == "" {
			thinking = d.AdditionalKwArgs.ReasoningContent
		}
		model := d.ResponseMetadata.ModelName
		if model == "" {
			model = fallbackModel
		}
		var calls []ParsedToolCall
		for i, tc := range d.ToolCalls {
			name := tc.Name
			if name == "" {
				name = "tool"
			}
			id := strings.TrimSpace(tc.ID)
			if id == "" {
				id = fmt.Sprintf("%s:%d", sourceUUID, i)
			}
			input := octopNormalizedJSON(tc.Args)
			calls = append(calls, ParsedToolCall{
				ToolUseID: id,
				ToolName:  name,
				Category:  NormalizeToolCategory(name),
				InputJSON: input,
			})
		}
		m := ParsedMessage{
			Role:          RoleAssistant,
			Content:       content,
			ContentLength: len(content),
			ThinkingText:  thinking,
			HasThinking:   thinking != "",
			HasToolUse:    len(calls) > 0,
			ToolCalls:     calls,
			Model:         model,
			Timestamp:     ts,
			SourceUUID:    sourceUUID,
		}
		octopApplyUsage(&m, d.UsageMetadata, d.ContextUsage)
		if m.Content == "" && m.ThinkingText == "" && len(m.ToolCalls) == 0 {
			if only, ok := usageOnlyMessage(m); ok {
				return only, true
			}
			return ParsedMessage{}, false
		}
		return m, true
	case "tool":
		content := octopContentText(ctx, d.Content)
		if content == "" {
			return ParsedMessage{}, false
		}
		// Default to standalone tool message; caller upgrades to result event
		// when a matching tool call was already emitted.
		return ParsedMessage{
			Role:          RoleTool,
			Content:       content,
			ContentLength: len(content),
			Model:         fallbackModel,
			Timestamp:     ts,
			SourceUUID:    sourceUUID,
		}, true
	}
	return ParsedMessage{}, false
}

func octopNormalizedJSON(raw jsontext.Value) string {
	if len(raw) == 0 || string(raw) == "null" {
		return "{}"
	}
	return string(raw)
}

func octopToolResultStatus(raw string) string {
	switch raw {
	case "error":
		return "errored"
	default:
		return "completed"
	}
}

func octopBuildThreadResults(
	ctx context.Context, dbPath string, data *octopThreadData,
	dbInfo os.FileInfo, machine string,
) (ParseResult, bool) {
	fallbackModel := octopStripModelPrefix(data.Thread.ModelRef)
	messages := make([]ParsedMessage, 0, len(data.Messages))
	// Track unresolved tool calls in emission order so duplicate IDs or
	// out-of-order results still pair with the first open call.
	type callLoc struct {
		msgIdx  int
		callIdx int
	}
	openCalls := make(map[string][]callLoc)

	for _, row := range data.Messages {
		if err := ctx.Err(); err != nil {
			return ParseResult{}, false
		}
		msg, ok := octopDecodeRow(ctx, row, fallbackModel)
		if !ok {
			continue
		}
		if msg.Role == RoleTool {
			toolCallID := gjson.GetBytes(
				[]byte(row.MessageJSON), "data.tool_call_id",
			).String()
			if locs, found := openCalls[toolCallID]; toolCallID != "" && found && len(locs) > 0 {
				loc := locs[0]
				openCalls[toolCallID] = locs[1:]
				target := &messages[loc.msgIdx].ToolCalls[loc.callIdx]
				content := msg.Content
				ts := msg.Timestamp
				if ts.IsZero() {
					ts = messages[loc.msgIdx].Timestamp
				}
				target.ResultEvents = append(target.ResultEvents, ParsedToolResultEvent{
					ToolUseID: target.ToolUseID,
					Source:    "tool_result",
					Status:    octopToolResultStatus(gjson.GetBytes([]byte(row.MessageJSON), "data.status").String()),
					Content:   content,
					Timestamp: ts,
				})
				continue
			}
		}
		if msg.Role == RoleAssistant {
			idx := len(messages)
			for ci, call := range msg.ToolCalls {
				openCalls[call.ToolUseID] = append(
					openCalls[call.ToolUseID], callLoc{msgIdx: idx, callIdx: ci},
				)
			}
		}
		msg.Ordinal = len(messages)
		messages = append(messages, msg)
	}
	if len(messages) == 0 {
		return ParseResult{}, false
	}

	startedAt := data.Thread.CreatedAt
	endedAt := data.Thread.UpdatedAt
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

	session := ParsedSession{
		ID:                 octopSessionID(data.Thread.ID),
		Agent:              AgentOctop,
		Machine:            machine,
		Project:            "octop",
		SessionName:        data.Thread.Title,
		SessionNamePresent: true,
		StartedAt:          startedAt,
		EndedAt:            endedAt,
		MessageCount:       len(messages),
	}
	for _, msg := range messages {
		if msg.Role == RoleUser {
			session.UserMessageCount++
			if session.FirstMessage == "" && msg.Content != "" {
				session.FirstMessage = truncate(
					strings.ReplaceAll(msg.Content, "\n", " "), 300,
				)
			}
		}
	}
	session.File = FileInfo{
		Path:  VirtualSourcePath(dbPath, data.Thread.ID),
		Size:  dbInfo.Size(),
		Mtime: endedAt.UnixNano(),
		Hash:  octopMemberFingerprintHash(data),
	}
	accumulateMessageTokenUsage(&session, messages)
	return ParseResult{Session: session, Messages: messages}, true
}

func octopCheapToken(data *octopThreadData) string {
	return strconv.FormatInt(data.Thread.UpdatedAt.UnixMilli(), 10)
}

func octopMemberFingerprintHash(data *octopThreadData) string {
	return "octop1:" + octopCheapToken(data) + ":" + octopMemberDigest(data)
}

func octopMemberDigest(data *octopThreadData) string {
	h := sha256.New()
	writeOctopField(h, "version", "octop1")
	writeOctopField(h, "thread_id", data.Thread.ID)
	writeOctopField(h, "title", data.Thread.Title)
	writeOctopField(h, "model_ref", data.Thread.ModelRef)
	writeOctopField(h, "agent_id", data.Thread.AgentID)
	writeOctopField(h, "channel_type", data.Thread.ChannelType)
	writeOctopField(h, "created_at", data.Thread.CreatedRaw)
	writeOctopField(h, "updated_at", data.Thread.UpdatedRaw)
	for _, row := range data.Messages {
		writeOctopField(h, "seq", strconv.FormatInt(row.Seq, 10))
		writeOctopField(h, "id", row.ID)
		writeOctopField(h, "role", row.Role)
		writeOctopField(h, "message", row.MessageJSON)
		writeOctopField(h, "created_at", row.CreatedRaw)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func writeOctopField(h hash.Hash, name, value string) {
	_, _ = fmt.Fprintf(h, "%d:%s=%d:%s\n", len(name), name, len(value), value)
}

func octopStoredToken(fileHash string) (string, bool) {
	parts := strings.Split(fileHash, ":")
	if len(parts) != 3 || parts[0] != "octop1" || parts[2] == "" {
		return "", false
	}
	return parts[2], true
}

func octopMemberExists(
	ctx context.Context, dbPath, memberID string,
) (bool, error) {
	threadID, ok := octopParseMemberID(memberID)
	if !ok {
		return false, nil
	}
	conn, err := openOctopDB(dbPath)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	if err := inspectOctopSchema(ctx, conn); err != nil {
		return false, err
	}
	data, found, err := octopLoadThread(ctx, conn, threadID)
	if err != nil || !found {
		return false, err
	}
	return len(data.Messages) > 0, nil
}

func octopContainerStateHash(ctx context.Context, dbPath string) (string, error) {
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

func octopDiscoverContainers(root string) []string {
	if root == "" {
		return nil
	}
	path := filepath.Join(root, OctopDBRelPath)
	if !IsRegularFile(path) {
		return nil
	}
	return []string{path}
}
