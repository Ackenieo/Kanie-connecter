package memory

import (
	"context"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

var snippetLabelRe = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,64}$`)

// ValidateSnippetPut validates and normalizes a snippet upsert request, enforcing the 20m TTL hard ceiling.
func ValidateSnippetPut(req c.SnippetPutRequest) (c.SnippetPutRequest, time.Duration, error) {
	if req.UserID == "" {
		return c.SnippetPutRequest{}, 0, c.Errorf(c.CodeInvalidArgument, "user_id required")
	}
	req.Label = strings.TrimSpace(req.Label)
	if !snippetLabelRe.MatchString(req.Label) {
		return c.SnippetPutRequest{}, 0, c.Errorf(c.CodeInvalidArgument, "invalid snippet label %q", req.Label)
	}
	if req.Content == "" {
		return c.SnippetPutRequest{}, 0, c.Errorf(c.CodeInvalidArgument, "snippet content required")
	}
	if len(req.Content) > c.MaxSnippetBytes {
		return c.SnippetPutRequest{}, 0, c.Errorf(c.CodeInvalidArgument, "snippet content exceeds %d bytes", c.MaxSnippetBytes)
	}
	req.Title = strings.TrimSpace(req.Title)
	req.Summary = truncateUTF8(strings.TrimSpace(req.Summary), c.MaxSnippetSummaryBytes)
	req.SourceClient = strings.TrimSpace(req.SourceClient)
	req.SourceSession = strings.TrimSpace(req.SourceSession)
	req.Tags = cleanTags(req.Tags)

	ttl := req.TTL
	if ttl == 0 {
		ttl = c.DefaultSnippetTTL
	}
	if ttl < c.MinSnippetTTL || ttl > c.MaxSnippetTTL {
		return c.SnippetPutRequest{}, 0, c.Errorf(c.CodeInvalidArgument, "snippet ttl must be between %s and %s", c.MinSnippetTTL, c.MaxSnippetTTL)
	}
	return req, ttl, nil
}

func cleanTags(tags []string) []string {
	if len(tags) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(tags))
	out := make([]string, 0, len(tags))
	for _, t := range tags {
		v := strings.TrimSpace(t)
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

// RunSnippetGC periodically deletes expired short-term snippets until ctx is cancelled.
func RunSnippetGC(ctx context.Context, store c.SnippetStore, interval time.Duration) {
	if store == nil || interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = store.SweepExpired(ctx)
		}
	}
}

type realSnippetClock struct{}

func (realSnippetClock) Now() time.Time { return time.Now().UTC() }

// InMemorySnippets implements c.SnippetStore with per-user isolation, LRU eviction, and hard <= 20m TTL.
type InMemorySnippets struct {
	mu     sync.Mutex
	clock  c.Clock
	byUser map[c.UserID]map[string]*c.MemorySnippet
}

// NewInMemorySnippets constructs a thread-safe in-memory SnippetStore.
func NewInMemorySnippets(clk c.Clock) *InMemorySnippets {
	if clk == nil {
		clk = realSnippetClock{}
	}
	return &InMemorySnippets{
		clock:  clk,
		byUser: make(map[c.UserID]map[string]*c.MemorySnippet),
	}
}

var _ c.SnippetStore = (*InMemorySnippets)(nil)

func cloneSnippet(s *c.MemorySnippet) c.MemorySnippet {
	out := *s
	out.Tags = slices.Clone(s.Tags)
	return out
}

func (s *InMemorySnippets) Put(_ context.Context, req c.SnippetPutRequest) (c.MemorySnippet, error) {
	norm, ttl, err := ValidateSnippetPut(req)
	if err != nil {
		return c.MemorySnippet{}, err
	}
	now := s.clock.Now().UTC()
	exp := now.Add(ttl)

	s.mu.Lock()
	defer s.mu.Unlock()

	um, ok := s.byUser[norm.UserID]
	if !ok {
		um = make(map[string]*c.MemorySnippet)
		s.byUser[norm.UserID] = um
	}
	for lbl, item := range um {
		if !item.ExpiresAt.After(now) {
			delete(um, lbl)
		}
	}

	id := c.NewSnippetID()
	if prev, exists := um[norm.Label]; exists {
		id = prev.ID
	}
	entry := &c.MemorySnippet{
		ID:             id,
		UserID:         norm.UserID,
		Label:          norm.Label,
		Title:          norm.Title,
		Summary:        norm.Summary,
		Content:        norm.Content,
		ContentBytes:   len(norm.Content),
		Tags:           slices.Clone(norm.Tags),
		SourceClient:   norm.SourceClient,
		SourceSession:  norm.SourceSession,
		CreatedAt:      now,
		LastAccessedAt: now,
		ExpiresAt:      exp,
		HitCount:       0,
	}
	um[norm.Label] = entry
	evictLRULocked(um, norm.Label)
	return cloneSnippet(entry), nil
}

func evictLRULocked(um map[string]*c.MemorySnippet, keepLabel string) {
	totalBytes := 0
	var candidates []*c.MemorySnippet
	for lbl, item := range um {
		totalBytes += item.ContentBytes
		if lbl != keepLabel {
			candidates = append(candidates, item)
		}
	}
	if len(um) <= c.MaxSnippetsPerUser && totalBytes <= c.MaxSnippetTotalBytesPerUser {
		return
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].LastAccessedAt.Equal(candidates[j].LastAccessedAt) {
			return candidates[i].LastAccessedAt.Before(candidates[j].LastAccessedAt)
		}
		return candidates[i].ID < candidates[j].ID
	})
	for _, cand := range candidates {
		if len(um) <= c.MaxSnippetsPerUser && totalBytes <= c.MaxSnippetTotalBytesPerUser {
			break
		}
		delete(um, cand.Label)
		totalBytes -= cand.ContentBytes
	}
}

func (s *InMemorySnippets) List(_ context.Context, user c.UserID, tag string, limit int) ([]c.SnippetMeta, error) {
	if user == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "user_id required")
	}
	if limit <= 0 || limit > c.MaxSnippetsPerUser {
		limit = c.MaxSnippetsPerUser
	}
	tag = strings.TrimSpace(tag)
	now := s.clock.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()
	um := s.byUser[user]
	var out []c.SnippetMeta
	for _, item := range um {
		if !item.ExpiresAt.After(now) {
			continue
		}
		if tag != "" && !slices.Contains(item.Tags, tag) {
			continue
		}
		out = append(out, c.SnippetMeta{
			ID:             item.ID,
			Label:          item.Label,
			Title:          item.Title,
			Summary:        item.Summary,
			ContentBytes:   item.ContentBytes,
			Tags:           slices.Clone(item.Tags),
			SourceClient:   item.SourceClient,
			SourceSession:  item.SourceSession,
			CreatedAt:      item.CreatedAt,
			LastAccessedAt: item.LastAccessedAt,
			ExpiresAt:      item.ExpiresAt,
			HitCount:       item.HitCount,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LastAccessedAt.Equal(out[j].LastAccessedAt) {
			return out[i].LastAccessedAt.After(out[j].LastAccessedAt)
		}
		return out[i].Label < out[j].Label
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *InMemorySnippets) Get(_ context.Context, user c.UserID, label string) (c.MemorySnippet, error) {
	if user == "" {
		return c.MemorySnippet{}, c.Errorf(c.CodeInvalidArgument, "user_id required")
	}
	label = strings.TrimSpace(label)
	now := s.clock.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.byUser[user][label]
	if !ok || !item.ExpiresAt.After(now) {
		return c.MemorySnippet{}, c.Errorf(c.CodeNotFound, "snippet %q not found", label)
	}
	// Reading refreshes LRU recency without extending the hard 20m absolute ExpiresAt.
	item.LastAccessedAt = now
	item.HitCount++
	return cloneSnippet(item), nil
}

func (s *InMemorySnippets) GetByLabels(_ context.Context, user c.UserID, labels []string) ([]c.MemorySnippet, error) {
	if user == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "user_id required")
	}
	now := s.clock.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()
	um := s.byUser[user]
	seen := make(map[string]struct{}, len(labels))
	var out []c.MemorySnippet
	for _, raw := range labels {
		lbl := strings.TrimSpace(raw)
		if lbl == "" {
			continue
		}
		if _, dup := seen[lbl]; dup {
			continue
		}
		seen[lbl] = struct{}{}
		item, ok := um[lbl]
		if !ok || !item.ExpiresAt.After(now) {
			continue
		}
		item.LastAccessedAt = now
		item.HitCount++
		out = append(out, cloneSnippet(item))
	}
	return out, nil
}

func (s *InMemorySnippets) Delete(_ context.Context, user c.UserID, label string) error {
	if user == "" {
		return c.Errorf(c.CodeInvalidArgument, "user_id required")
	}
	label = strings.TrimSpace(label)
	now := s.clock.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()
	um := s.byUser[user]
	item, ok := um[label]
	if !ok || !item.ExpiresAt.After(now) {
		delete(um, label)
		return c.Errorf(c.CodeNotFound, "snippet %q not found", label)
	}
	delete(um, label)
	return nil
}

func (s *InMemorySnippets) SweepExpired(_ context.Context) (int64, error) {
	now := s.clock.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	var removed int64
	for uid, um := range s.byUser {
		for lbl, item := range um {
			if !item.ExpiresAt.After(now) {
				delete(um, lbl)
				removed++
			}
		}
		if len(um) == 0 {
			delete(s.byUser, uid)
		}
	}
	return removed, nil
}
