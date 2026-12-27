package parser

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

func newAlmaProviderFactory(def AgentDef) ProviderFactory {
	return NewSourceSetFactory(
		def,
		almaProviderCapabilities(),
		func(cfg ProviderConfig) SourceSet {
			return almaSourceSet{
				multiSessionContainerSourceSet: NewMultiSessionContainerSourceSet(
					AgentAlma,
					cfg.Roots,
					WithContainerDiscovery(almaDiscoverContainers),
					WithWatchRoots(almaWatchRoots),
					WithChangedPathClassifier(almaClassifyPath),
					WithMemberLookup(almaFindMember),
					WithContextFingerprint(almaFingerprintSource),
					WithContextContainerParseEach(almaParseContainerEach),
					WithContextMemberParse(almaParseMember),
					WithMemberPresence(almaMemberPresent),
					WithBatchMemberPresence(almaBatchMemberPresent),
					WithMemberChangeTokens(almaMemberTokens, almaStoredToken),
				),
			}
		},
	)
}

type almaSourceSet struct {
	multiSessionContainerSourceSet
}

func (s almaSourceSet) Parse(
	ctx context.Context, req ParseRequest,
) (ParseOutcome, error) {
	outcome, err := s.multiSessionContainerSourceSet.Parse(ctx, req)
	if err == nil {
		return outcome, nil
	}
	var unsupported *almaUnsupportedSchemaError
	if errors.As(err, &unsupported) {
		return unsupportedMultiSessionOutcome(), nil
	}
	return ParseOutcome{}, err
}

func almaWatchRoots(roots []string) []WatchRoot {
	out := make([]WatchRoot, 0, len(roots))
	for _, root := range roots {
		out = append(out, WatchRoot{
			Path:         root,
			Recursive:    false,
			IncludeGlobs: []string{AlmaDBRelPath, AlmaDBRelPath + "-*"},
			DebounceKey:  string(AgentAlma) + ":db:" + root,
		})
	}
	return out
}

func almaClassifyPath(
	root, path string, allowMissing bool,
) (multiSessionMatch, bool) {
	return classifySQLiteContainerPath(
		root, path, AlmaDBRelPath, allowMissing, true, parseAlmaVirtualPath,
	)
}

func almaFindMember(
	ctx context.Context, root, rawID string,
) (multiSessionMatch, bool) {
	if root == "" {
		return multiSessionMatch{}, false
	}
	if _, _, ok := parseAlmaMemberID(rawID); !ok {
		return multiSessionMatch{}, false
	}
	dbPath := filepath.Join(root, AlmaDBRelPath)
	exists, err := almaMemberExists(ctx, dbPath, rawID)
	if err != nil || !exists {
		return multiSessionMatch{}, false
	}
	return multiSessionMatch{
		Path:      VirtualSourcePath(dbPath, rawID),
		Container: dbPath,
		MemberID:  rawID,
	}, true
}

func almaFingerprintSource(
	ctx context.Context, src multiSessionSource,
) (SourceFingerprint, error) {
	info, err := os.Stat(src.Container)
	if err != nil {
		if os.IsNotExist(err) {
			return SourceFingerprint{}, nil
		}
		return SourceFingerprint{}, fmt.Errorf("stat %s: %w", src.Container, err)
	}
	fingerprint := SourceFingerprint{Size: info.Size()}
	if mtime, err := sqliteDBCompositeMtime(
		src.Container, sqliteDBJournalSuffixes,
	); err == nil {
		fingerprint.MTimeNS = mtime
	} else {
		fingerprint.MTimeNS = info.ModTime().UnixNano()
	}
	if src.MemberID == "" {
		stateHash, err := almaContainerStateHash(ctx, src.Container)
		if err != nil {
			return SourceFingerprint{}, err
		}
		fingerprint.Hash = stateHash
		return fingerprint, nil
	}

	threadID, taskID, ok := parseAlmaMemberID(src.MemberID)
	if !ok {
		return SourceFingerprint{}, nil
	}
	conn, err := openAlmaDB(src.Container)
	if err != nil {
		return SourceFingerprint{}, err
	}
	defer conn.Close()
	schema, err := inspectAlmaSchema(ctx, conn)
	if err != nil {
		return SourceFingerprint{}, err
	}
	data, found, err := almaLoadThread(ctx, conn, schema, threadID)
	if err != nil {
		return SourceFingerprint{}, err
	}
	if !found || !almaDataHasMember(data, taskID) {
		return SourceFingerprint{}, nil
	}
	if !data.Thread.UpdatedAt.IsZero() {
		fingerprint.MTimeNS = data.Thread.UpdatedAt.UnixNano()
	}
	fingerprint.Hash = almaMemberFingerprintHash(data, taskID)
	return fingerprint, nil
}

func almaMemberPresent(ctx context.Context, src multiSessionSource) bool {
	if src.MemberID == "" {
		return IsRegularFile(src.Container)
	}
	exists, err := almaMemberExists(ctx, src.Container, src.MemberID)
	return err != nil || exists
}

func almaBatchMemberPresent(
	ctx context.Context,
	container multiSessionSource,
	members []multiSessionSource,
) map[string]bool {
	present := make(map[string]bool, len(members))
	conn, err := openAlmaDB(container.Container)
	if err != nil {
		for _, member := range members {
			present[member.Path] = true
		}
		return present
	}
	defer conn.Close()
	schema, err := inspectAlmaSchema(ctx, conn)
	if err != nil {
		for _, member := range members {
			present[member.Path] = true
		}
		return present
	}
	loaded := make(map[string]*almaThreadData)
	for _, member := range members {
		threadID, taskID, ok := parseAlmaMemberID(member.MemberID)
		if !ok {
			present[member.Path] = false
			continue
		}
		data, cached := loaded[threadID]
		if !cached {
			data, _, err = almaLoadThread(ctx, conn, schema, threadID)
			if err != nil {
				for _, remaining := range members {
					present[remaining.Path] = true
				}
				return present
			}
			loaded[threadID] = data
		}
		present[member.Path] = data != nil && almaDataHasMember(data, taskID)
	}
	return present
}

func almaMemberTokens(
	ctx context.Context,
	src multiSessionSource,
	yield func(multiSessionMemberToken) error,
) error {
	conn, err := openAlmaDB(src.Container)
	if err != nil {
		return err
	}
	defer conn.Close()
	schema, err := inspectAlmaSchema(ctx, conn)
	if err != nil {
		return err
	}
	threadIDs, err := almaListThreadIDs(ctx, conn)
	if err != nil {
		return err
	}
	var tokens []multiSessionMemberToken
	for _, threadID := range threadIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, found, err := almaLoadThread(ctx, conn, schema, threadID)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		for _, memberID := range almaMemberIDsForData(data) {
			_, taskID, _ := parseAlmaMemberID(memberID)
			tokens = append(tokens, multiSessionMemberToken{
				Path:     VirtualSourcePath(src.Container, memberID),
				MemberID: memberID,
				Token:    almaMemberDigest(data, taskID),
			})
		}
	}
	sort.Slice(tokens, func(i, j int) bool {
		return tokens[i].Path < tokens[j].Path
	})
	for _, token := range tokens {
		if err := yield(token); err != nil {
			return err
		}
	}
	return nil
}

func almaParseMember(
	ctx context.Context, src multiSessionSource, req ParseRequest,
) (*ParseResult, error) {
	dbInfo, err := os.Stat(src.Container)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	threadID, taskID, ok := parseAlmaMemberID(src.MemberID)
	if !ok {
		return nil, nil
	}
	conn, err := openAlmaDB(src.Container)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	schema, err := inspectAlmaSchema(ctx, conn)
	if err != nil {
		return nil, err
	}
	data, found, err := almaLoadThread(ctx, conn, schema, threadID)
	if err != nil || !found {
		return nil, err
	}
	results := almaBuildThreadResults(
		ctx, src.Container, data, dbInfo, req.Machine,
	)
	wantID := almaSessionID(threadID, taskID)
	for i := range results {
		if results[i].Session.ID == wantID {
			return &results[i], nil
		}
	}
	return nil, nil
}

func almaParseContainerEach(
	ctx context.Context,
	src multiSessionSource,
	req ParseRequest,
	yield func(ParseResult) error,
) error {
	dbInfo, err := os.Stat(src.Container)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	conn, err := openAlmaDB(src.Container)
	if err != nil {
		return err
	}
	defer conn.Close()
	schema, err := inspectAlmaSchema(ctx, conn)
	if err != nil {
		return err
	}
	threadIDs, err := almaListThreadIDs(ctx, conn)
	if err != nil {
		return err
	}
	for _, threadID := range threadIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, found, err := almaLoadThread(ctx, conn, schema, threadID)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		for _, result := range almaBuildThreadResults(
			ctx, src.Container, data, dbInfo, req.Machine,
		) {
			if err := yield(result); err != nil {
				return err
			}
		}
	}
	return nil
}

func almaProviderCapabilities() Capabilities {
	source := multiSessionContainerSourceCapabilities(
		CapabilitySupported,
		CapabilitySupported,
	)
	source.PersistentArchive = CapabilitySupported
	source.StoredMemberFreshnessListing = CapabilitySupported
	return Capabilities{
		Source: source,
		Content: ContentCapabilities{
			FirstMessage:         CapabilitySupported,
			SessionName:          CapabilitySupported,
			Cwd:                  CapabilitySupported,
			GitBranch:            CapabilitySupported,
			Relationships:        CapabilitySupported,
			Subagents:            CapabilitySupported,
			Thinking:             CapabilitySupported,
			ToolCalls:            CapabilitySupported,
			ToolResults:          CapabilitySupported,
			ToolResultEvents:     CapabilitySupported,
			PerMessageTokenUsage: CapabilitySupported,
			AggregateUsageEvents: CapabilitySupported,
			Model:                CapabilitySupported,
		},
		Sync: ProviderSyncSemantics{
			FingerprintHashInCacheKey:           true,
			FingerprintHashRequiredForFreshness: true,
			UnchangedResults:                    UnchangedResultMTimeAndHash,
		},
	}
}

// IsAlmaContainerSource reports whether source addresses Alma's whole
// chat_threads.db container rather than one virtual member.
func IsAlmaContainerSource(source SourceRef) bool {
	if source.Provider != AgentAlma {
		return false
	}
	path := providerSourcePath(source)
	if path == "" {
		return false
	}
	_, _, virtual := parseAlmaVirtualPath(path)
	return !virtual
}
