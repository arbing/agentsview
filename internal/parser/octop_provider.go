// ABOUTME: Multi-session container provider for Octop's octop.db, exposing
// ABOUTME: each thread as one virtual session.
package parser

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

func newOctopProviderFactory(def AgentDef) ProviderFactory {
	return NewSourceSetFactory(
		def,
		octopProviderCapabilities(),
		func(cfg ProviderConfig) SourceSet {
			return octopSourceSet{
				multiSessionContainerSourceSet: NewMultiSessionContainerSourceSet(
					AgentOctop,
					cfg.Roots,
					WithContainerDiscovery(octopDiscoverContainers),
					WithWatchRoots(octopWatchRoots),
					WithChangedPathClassifier(octopClassifyPath),
					WithMemberLookup(octopFindMember),
					WithContextFingerprint(octopFingerprintSource),
					WithContextContainerParseEach(octopParseContainerEach),
					WithContextMemberParse(octopParseMember),
					WithMemberPresence(octopMemberPresent),
					WithBatchMemberPresence(octopBatchMemberPresent),
					WithMemberChangeTokens(octopMemberTokens, octopStoredToken),
				),
			}
		},
	)
}

type octopSourceSet struct {
	multiSessionContainerSourceSet
}

func (s octopSourceSet) Parse(
	ctx context.Context, req ParseRequest,
) (ParseOutcome, error) {
	outcome, err := s.multiSessionContainerSourceSet.Parse(ctx, req)
	if err == nil {
		return outcome, nil
	}
	var unsupported *octopUnsupportedSchemaError
	if errors.As(err, &unsupported) {
		return unsupportedMultiSessionOutcome(), nil
	}
	return ParseOutcome{}, err
}

func octopWatchRoots(roots []string) []WatchRoot {
	out := make([]WatchRoot, 0, len(roots))
	for _, root := range roots {
		out = append(out, WatchRoot{
			Path:         root,
			Recursive:    false,
			IncludeGlobs: []string{OctopDBRelPath, OctopDBRelPath + "-*"},
			DebounceKey:  string(AgentOctop) + ":db:" + root,
		})
	}
	return out
}

func octopClassifyPath(
	root, path string, allowMissing bool,
) (multiSessionMatch, bool) {
	return classifySQLiteContainerPath(
		root, path, OctopDBRelPath, allowMissing, true, parseOctopVirtualPath,
	)
}

func octopFindMember(
	ctx context.Context, root, rawID string,
) (multiSessionMatch, bool) {
	if root == "" {
		return multiSessionMatch{}, false
	}
	if _, ok := octopParseMemberID(rawID); !ok {
		return multiSessionMatch{}, false
	}
	dbPath := filepath.Join(root, OctopDBRelPath)
	exists, err := octopMemberExists(ctx, dbPath, rawID)
	if err != nil || !exists {
		return multiSessionMatch{}, false
	}
	return multiSessionMatch{
		Path:      VirtualSourcePath(dbPath, rawID),
		Container: dbPath,
		MemberID:  rawID,
	}, true
}

func octopFingerprintSource(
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
		stateHash, err := octopContainerStateHash(ctx, src.Container)
		if err != nil {
			return SourceFingerprint{}, err
		}
		fingerprint.Hash = stateHash
		return fingerprint, nil
	}

	threadID, ok := octopParseMemberID(src.MemberID)
	if !ok {
		return SourceFingerprint{}, nil
	}
	conn, err := openOctopDB(src.Container)
	if err != nil {
		return SourceFingerprint{}, err
	}
	defer conn.Close()
	if err := inspectOctopSchema(ctx, conn); err != nil {
		return SourceFingerprint{}, err
	}
	data, found, err := octopLoadThread(ctx, conn, threadID)
	if err != nil || !found || len(data.Messages) == 0 {
		return SourceFingerprint{}, err
	}
	if !data.Thread.UpdatedAt.IsZero() {
		fingerprint.MTimeNS = data.Thread.UpdatedAt.UnixNano()
	}
	fingerprint.Hash = octopMemberFingerprintHash(data)
	return fingerprint, nil
}

func octopMemberPresent(ctx context.Context, src multiSessionSource) bool {
	if src.MemberID == "" {
		return IsRegularFile(src.Container)
	}
	exists, err := octopMemberExists(ctx, src.Container, src.MemberID)
	return err != nil || exists
}

func octopBatchMemberPresent(
	ctx context.Context,
	container multiSessionSource,
	members []multiSessionSource,
) map[string]bool {
	present := make(map[string]bool, len(members))
	conn, err := openOctopDB(container.Container)
	if err != nil {
		for _, member := range members {
			present[member.Path] = true
		}
		return present
	}
	defer conn.Close()
	if err := inspectOctopSchema(ctx, conn); err != nil {
		for _, member := range members {
			present[member.Path] = true
		}
		return present
	}
	loaded := make(map[string]*octopThreadData)
	for _, member := range members {
		threadID, ok := octopParseMemberID(member.MemberID)
		if !ok {
			present[member.Path] = false
			continue
		}
		data, cached := loaded[threadID]
		if !cached {
			data, _, err = octopLoadThread(ctx, conn, threadID)
			if err != nil {
				for _, remaining := range members {
					present[remaining.Path] = true
				}
				return present
			}
			loaded[threadID] = data
		}
		present[member.Path] = data != nil && len(data.Messages) > 0
	}
	return present
}

func octopMemberTokens(
	ctx context.Context,
	src multiSessionSource,
	yield func(multiSessionMemberToken) error,
) error {
	conn, err := openOctopDB(src.Container)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := inspectOctopSchema(ctx, conn); err != nil {
		return err
	}
	threadIDs, err := octopListThreadIDs(ctx, conn)
	if err != nil {
		return err
	}
	var tokens []multiSessionMemberToken
	for _, threadID := range threadIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, found, err := octopLoadThread(ctx, conn, threadID)
		if err != nil {
			return err
		}
		if !found || len(data.Messages) == 0 {
			continue
		}
		tokens = append(tokens, multiSessionMemberToken{
			Path:     VirtualSourcePath(src.Container, threadID),
			MemberID: threadID,
			Token:    octopMemberDigest(data),
		})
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

func octopParseMember(
	ctx context.Context, src multiSessionSource, req ParseRequest,
) (*ParseResult, error) {
	dbInfo, err := os.Stat(src.Container)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	threadID, ok := octopParseMemberID(src.MemberID)
	if !ok {
		return nil, nil
	}
	conn, err := openOctopDB(src.Container)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err := inspectOctopSchema(ctx, conn); err != nil {
		return nil, err
	}
	data, found, err := octopLoadThread(ctx, conn, threadID)
	if err != nil || !found {
		return nil, err
	}
	result, ok := octopBuildThreadResults(
		ctx, src.Container, data, dbInfo, req.Machine,
	)
	if !ok {
		return nil, nil
	}
	return &result, nil
}

func octopParseContainerEach(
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
	conn, err := openOctopDB(src.Container)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := inspectOctopSchema(ctx, conn); err != nil {
		return err
	}
	threadIDs, err := octopListThreadIDs(ctx, conn)
	if err != nil {
		return err
	}
	for _, threadID := range threadIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, found, err := octopLoadThread(ctx, conn, threadID)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		result, ok := octopBuildThreadResults(
			ctx, src.Container, data, dbInfo, req.Machine,
		)
		if !ok {
			continue
		}
		if err := yield(result); err != nil {
			return err
		}
	}
	return nil
}

func octopProviderCapabilities() Capabilities {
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
			Thinking:             CapabilitySupported,
			ToolCalls:            CapabilitySupported,
			ToolResults:          CapabilitySupported,
			ToolResultEvents:     CapabilitySupported,
			PerMessageTokenUsage: CapabilitySupported,
			Model:                CapabilitySupported,
		},
		Sync: ProviderSyncSemantics{
			FingerprintHashInCacheKey:           true,
			FingerprintHashRequiredForFreshness: true,
			UnchangedResults:                    UnchangedResultMTimeAndHash,
		},
	}
}

// IsOctopContainerSource reports whether source addresses Octop's whole
// octop.db container rather than one virtual member.
func IsOctopContainerSource(source SourceRef) bool {
	if source.Provider != AgentOctop {
		return false
	}
	path := providerSourcePath(source)
	if path == "" {
		return false
	}
	_, _, virtual := parseOctopVirtualPath(path)
	return !virtual
}
