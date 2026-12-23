package mvcc

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "broker.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("open test store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestExtractGoSymbols(t *testing.T) {
	src := []byte(`package api

import (
	"net/http"
)

type User struct {
	ID   string
	Name string
}

var DefaultTimeout = 30

func RegisterRoutes(r Router) {
	r.Post("/v1/foo", handleFoo)
	r.Get("/v1/bar", handleBar)
}

func (u *User) FullName() string {
	return u.Name
}
`)
	syms, err := ExtractGoSymbols("internal/api/routes.go", src, []string{"RegisterRoutes"})
	if err != nil {
		t.Fatalf("ExtractGoSymbols failed: %v", err)
	}
	got := make(map[string]SymbolInfo, len(syms))
	for _, s := range syms {
		got[s.ID] = s
	}

	wantIDs := []string{
		"go:internal/api/routes.go::imports",
		"go:internal/api/routes.go::type:User",
		"go:internal/api/routes.go::type:User#ID",
		"go:internal/api/routes.go::type:User#Name",
		"go:internal/api/routes.go::var:DefaultTimeout",
		"go:internal/api/routes.go::func:RegisterRoutes",
		"go:internal/api/routes.go::func:RegisterRoutes@call:POST:/v1/foo",
		"go:internal/api/routes.go::func:RegisterRoutes@call:GET:/v1/bar",
		"go:internal/api/routes.go::method:User.FullName",
	}
	for _, id := range wantIDs {
		if _, ok := got[id]; !ok {
			t.Errorf("missing expected symbol %q; got keys=%v", id, keysOf(got))
		}
	}

	// Syntax error must return conservative file-level fallback.
	badSyms, badErr := ExtractGoSymbols("internal/api/broken.go", []byte("package api\nfunc {"), nil)
	if badErr == nil {
		t.Fatal("expected parse error for invalid Go source")
	}
	if len(badSyms) != 1 || !badSyms[0].Fallback || badSyms[0].ID != "go:internal/api/broken.go::file" {
		t.Fatalf("unexpected fallback symbols: %+v", badSyms)
	}
}

func keysOf(m map[string]SymbolInfo) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestExtractTSSymbols(t *testing.T) {
	src := []byte(`// header comment
export interface Widget {
  id: string;
  label: string;
}

export type WidgetID = string;

export class WidgetStore {
  private items: Widget[] = [];
  add(w: Widget) {
    const msg = ` + "`added ${w.id} (${items.length})`" + `;
    this.items.push(w);
    return msg;
  }
}

export async function fetchWidgets(): Promise<Widget[]> {
  return [];
}

export const API_BASE = "/v1/widgets";

export enum WidgetState {
  Active = "active",
  Archived = "archived",
}
`)
	syms, err := ExtractTSSymbols("ui/src/widget.ts", src)
	if err != nil {
		t.Fatalf("ExtractTSSymbols failed: %v", err)
	}
	got := make(map[string]SymbolInfo, len(syms))
	for _, s := range syms {
		got[s.ID] = s
	}

	want := []string{
		"ts:ui/src/widget.ts::interface:Widget",
		"ts:ui/src/widget.ts::type:WidgetID",
		"ts:ui/src/widget.ts::class:WidgetStore",
		"ts:ui/src/widget.ts::function:fetchWidgets",
		"ts:ui/src/widget.ts::const:API_BASE",
		"ts:ui/src/widget.ts::enum:WidgetState",
	}
	for _, id := range want {
		if _, ok := got[id]; !ok {
			t.Errorf("missing expected TS symbol %q; got=%v", id, keysOf(got))
		}
	}

	// Unbalanced brace triggers conservative file-level fallback.
	badSyms, badErr := ExtractTSSymbols("ui/src/broken.ts", []byte("export function oops() { if (true) {"), )
	if badErr == nil {
		t.Fatal("expected syntax error for unbalanced TS source")
	}
	if len(badSyms) != 1 || !badSyms[0].Fallback || badSyms[0].ID != "ts:ui/src/broken.ts::file" {
		t.Fatalf("expected file fallback, got %+v", badSyms)
	}
}

func TestLeaseStoreLifecycleAndConflicts(t *testing.T) {
	st := openTestStore(t)
	ls := NewLeaseStore(st)
	baseNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	ls.Now = func() time.Time { return baseNow }
	ctx := context.Background()

	// Disjoint ADD_NEW call sites inside the same hub function MUST be allowed.
	l1, err := ls.AcquireTentative(ctx, model.SymbolLease{
		RepoRoot:  "/repo",
		RelPath:   "api/routes.go",
		SymbolID:  "go:api/routes.go::func:Routes@call:POST:/v1/a",
		SessionID: "sess-a",
		Intent:    IntentAddNew,
		SigHash:   "h1",
	})
	if err != nil {
		t.Fatalf("acquire l1 failed: %v", err)
	}
	if l1.State != LeaseStateTentative || l1.ExpiresAt.Sub(baseNow) != DefaultTentativeTTL {
		t.Fatalf("unexpected tentative lease: %+v", l1)
	}

	if _, err := ls.AcquireTentative(ctx, model.SymbolLease{
		RepoRoot:  "/repo",
		RelPath:   "api/routes.go",
		SymbolID:  "go:api/routes.go::func:Routes@call:POST:/v1/b",
		SessionID: "sess-b",
		Intent:    IntentAddNew,
		SigHash:   "h2",
	}); err != nil {
		t.Fatalf("disjoint ADD_NEW in hub func should succeed: %v", err)
	}

	// Duplicate exact @call: route ADD_NEW MUST be denied.
	if _, err := ls.AcquireTentative(ctx, model.SymbolLease{
		RepoRoot:  "/repo",
		RelPath:   "api/routes.go",
		SymbolID:  "go:api/routes.go::func:Routes@call:POST:/v1/a",
		SessionID: "sess-c",
		Intent:    IntentAddNew,
	}); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("expected ErrLeaseConflict on duplicate call site, got %v", err)
	}

	// MODIFY_SIG on parent hub function MUST conflict with child @call: lease.
	if _, err := ls.AcquireTentative(ctx, model.SymbolLease{
		RepoRoot:  "/repo",
		RelPath:   "api/routes.go",
		SymbolID:  "go:api/routes.go::func:Routes",
		SessionID: "sess-c",
		Intent:    IntentModifySig,
	}); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("expected ErrLeaseConflict on parent MODIFY_SIG, got %v", err)
	}

	// Concurrent MODIFY_BODY on same symbol MUST be denied.
	if _, err := ls.AcquireTentative(ctx, model.SymbolLease{
		RepoRoot:  "/repo",
		RelPath:   "svc/handler.go",
		SymbolID:  "go:svc/handler.go::func:Run",
		SessionID: "sess-a",
		Intent:    IntentModifyBody,
	}); err != nil {
		t.Fatalf("acquire MODIFY_BODY failed: %v", err)
	}
	if conflict, err := ls.CheckConflict(ctx, model.SymbolLease{
		RepoRoot:  "/repo",
		RelPath:   "svc/handler.go",
		SymbolID:  "go:svc/handler.go::func:Run",
		SessionID: "sess-b",
		Intent:    IntentModifyBody,
	}); err != nil || conflict == nil {
		t.Fatalf("expected conflict on concurrent MODIFY_BODY, got conflict=%v err=%v", conflict, err)
	}

	// Commit and verify TTL expiry frees the lease.
	if err := ls.Commit(ctx, "/repo", "svc/handler.go", "go:svc/handler.go::func:Run", "sess-a", "sig2", time.Minute); err != nil {
		t.Fatalf("commit failed: %v", err)
	}
	ls.Now = func() time.Time { return baseNow.Add(2 * time.Minute) }
	if _, err := ls.AcquireTentative(ctx, model.SymbolLease{
		RepoRoot:  "/repo",
		RelPath:   "svc/handler.go",
		SymbolID:  "go:svc/handler.go::func:Run",
		SessionID: "sess-b",
		Intent:    IntentModifyBody,
	}); err != nil {
		t.Fatalf("expired lease should allow re-acquire: %v", err)
	}

	// Release clears active lease.
	if err := ls.Release(ctx, "/repo", "svc/handler.go", "go:svc/handler.go::func:Run", "sess-b"); err != nil {
		t.Fatalf("release failed: %v", err)
	}
	active, err := ls.ListActive(ctx, "/repo", "svc/handler.go")
	if err != nil || len(active) != 0 {
		t.Fatalf("expected 0 active leases after release, got %v (err=%v)", active, err)
	}
}

func TestLeaseStoreConcurrentRace(t *testing.T) {
	st := openTestStore(t)
	ls := NewLeaseStore(st)
	ctx := context.Background()

	const workers = 16
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		winners int
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := ls.AcquireTentative(ctx, model.SymbolLease{
				RepoRoot:  "/repo",
				RelPath:   "shared.go",
				SymbolID:  "go:shared.go::func:Hot",
				SessionID: "sess-" + string(rune('a'+idx)),
				Intent:    IntentModifyBody,
			})
			if err == nil {
				mu.Lock()
				winners++
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	if winners != 1 {
		t.Fatalf("expected exactly 1 winner under BEGIN IMMEDIATE, got %d", winners)
	}
}

func TestResolveASTMergeWhitelistAndRejects(t *testing.T) {
	base := []byte(`package api

import "net/http"

func RegisterRoutes(r Router) {
	r.Get("/v1/health", healthHandler)
}
`)
	ours := []byte(`package api

import (
	"fmt"
	"net/http"
)

type Alpha struct{ Name string }

const AlphaVersion = "1"

func RegisterRoutes(r Router) {
	r.Get("/v1/health", healthHandler)
	r.Post("/v1/alpha", alphaHandler)
}

func alphaHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Fprint(w, AlphaVersion)
}
`)
	theirs := []byte(`package api

import (
	"net/http"
	"strings"
)

type Beta struct{ Code string }

const BetaVersion = "2"

func RegisterRoutes(r Router) {
	r.Get("/v1/health", healthHandler)
	r.Post("/v1/beta", betaHandler)
}

func betaHandler(w http.ResponseWriter, r *http.Request) {
	_, _ = w.Write([]byte(strings.ToUpper(BetaVersion)))
}
`)

	resAB, err := ResolveASTMerge(model.ASTMergeInput{
		RelPath:       "api/routes.go",
		Language:      "go",
		BaseContent:   base,
		OursContent:   ours,
		TheirsContent: theirs,
		HubFuncs:      []string{"RegisterRoutes"},
	})
	if err != nil {
		t.Fatalf("ResolveASTMerge error: %v", err)
	}
	if !resAB.Merged {
		t.Fatalf("expected clean AST merge, got conflict=%s detail=%s", resAB.ConflictCode, resAB.Detail)
	}
	// Verify deterministic commutativity.
	resBA, err := ResolveASTMerge(model.ASTMergeInput{
		RelPath:       "api/routes.go",
		Language:      "go",
		BaseContent:   base,
		OursContent:   theirs,
		TheirsContent: ours,
		HubFuncs:      []string{"RegisterRoutes"},
	})
	if err != nil || !resBA.Merged {
		t.Fatalf("reverse AST merge failed: %+v err=%v", resBA, err)
	}
	if resAB.RecipeHash != resBA.RecipeHash || string(resAB.MergedContent) != string(resBA.MergedContent) {
		t.Fatalf("AST merge is not commutative/deterministic:\nAB=%s\nBA=%s", resAB.RecipeHash, resBA.RecipeHash)
	}
	if _, err := parser.ParseFile(token.NewFileSet(), "api/routes.go", resAB.MergedContent, parser.AllErrors); err != nil {
		t.Fatalf("merged Go source failed re-parse: %v", err)
	}

	rejectCases := []struct {
		name     string
		ours     string
		theirs   string
		wantCode string
	}{
		{
			name:     "blank side-effect import",
			ours:     "package api\nimport (\n\t\"net/http\"\n\t_ \"lib/pq\"\n)\nfunc RegisterRoutes(r Router) { r.Get(\"/v1/health\", healthHandler) }\n",
			theirs:   string(base),
			wantCode: ConflictSemanticOrder,
		},
		{
			name:     "dot import",
			ours:     "package api\nimport (\n\t\"net/http\"\n\t. \"fmt\"\n)\nfunc RegisterRoutes(r Router) { r.Get(\"/v1/health\", healthHandler) }\n",
			theirs:   string(base),
			wantCode: ConflictSemanticOrder,
		},
		{
			name:     "init func",
			ours:     string(base) + "\nfunc init() {}\n",
			theirs:   string(base),
			wantCode: ConflictSemanticOrder,
		},
		{
			name:     "iota const",
			ours:     string(base) + "\nconst (\n\tA = iota\n\tB\n)\n",
			theirs:   string(base),
			wantCode: ConflictSemanticOrder,
		},
		{
			name:     "middleware Use",
			ours:     "package api\nimport \"net/http\"\nfunc RegisterRoutes(r Router) {\n\tr.Get(\"/v1/health\", healthHandler)\n\tr.Use(authMW)\n}\n",
			theirs:   string(base),
			wantCode: ConflictSemanticOrder,
		},
		{
			name:     "middleware Group",
			ours:     "package api\nimport \"net/http\"\nfunc RegisterRoutes(r Router) {\n\tr.Get(\"/v1/health\", healthHandler)\n\tr.Group(func(sub Router) {})\n}\n",
			theirs:   string(base),
			wantCode: ConflictSemanticOrder,
		},
		{
			name:     "radix param vs static collision",
			ours:     "package api\nimport \"net/http\"\nfunc RegisterRoutes(r Router) {\n\tr.Get(\"/v1/health\", healthHandler)\n\tr.Get(\"/v1/items/{id}\", itemByID)\n}\n",
			theirs:   "package api\nimport \"net/http\"\nfunc RegisterRoutes(r Router) {\n\tr.Get(\"/v1/health\", healthHandler)\n\tr.Get(\"/v1/items/export\", exportItems)\n}\n",
			wantCode: ConflictSemanticOrder,
		},
		{
			name:     "wildcard collision",
			ours:     "package api\nimport \"net/http\"\nfunc RegisterRoutes(r Router) {\n\tr.Get(\"/v1/health\", healthHandler)\n\tr.Get(\"/v1/files/*\", serveFiles)\n}\n",
			theirs:   "package api\nimport \"net/http\"\nfunc RegisterRoutes(r Router) {\n\tr.Get(\"/v1/health\", healthHandler)\n\tr.Get(\"/v1/files/meta\", metaFiles)\n}\n",
			wantCode: ConflictSemanticOrder,
		},
		{
			name:     "non-additive existing func edit",
			ours:     "package api\nimport \"net/http\"\nfunc RegisterRoutes(r Router) {\n\tr.Get(\"/v1/healthz\", healthHandler)\n}\n",
			theirs:   string(base),
			wantCode: ConflictSemanticOrder,
		},
		{
			name:     "duplicate route",
			ours:     "package api\nimport \"net/http\"\nfunc RegisterRoutes(r Router) {\n\tr.Get(\"/v1/health\", healthHandler)\n\tr.Post(\"/v1/dup\", a)\n}\n",
			theirs:   "package api\nimport \"net/http\"\nfunc RegisterRoutes(r Router) {\n\tr.Get(\"/v1/health\", healthHandler)\n\tr.Post(\"/v1/dup\", b)\n}\n",
			wantCode: ConflictNonAdditive,
		},
		{
			name:     "package-level var",
			ours:     string(base) + "\nvar GlobalState = 1\n",
			theirs:   string(base),
			wantCode: ConflictSemanticOrder,
		},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := ResolveASTMerge(model.ASTMergeInput{
				RelPath:       "api/routes.go",
				Language:      "go",
				BaseContent:   base,
				OursContent:   []byte(tc.ours),
				TheirsContent: []byte(tc.theirs),
				HubFuncs:      []string{"RegisterRoutes"},
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.Merged {
				t.Fatalf("case %q should have been rejected, got merged:\n%s", tc.name, res.MergedContent)
			}
			if res.ConflictCode != tc.wantCode {
				t.Fatalf("case %q: got conflict code %q, want %q (detail: %s)", tc.name, res.ConflictCode, tc.wantCode, res.Detail)
			}
		})
	}
}

func TestSequenceAllocator(t *testing.T) {
	st := openTestStore(t)
	sa := NewSequenceAllocator(st)
	ctx := context.Background()

	if err := sa.SeedHighWaterMark(ctx, "/repo", "sql", 14); err != nil {
		t.Fatalf("seed hwm failed: %v", err)
	}

	l1, err := sa.ReserveNext(ctx, "/repo", "sql", "sess-a", "add_users", "migrations/%05d_%s.sql", time.Minute)
	if err != nil {
		t.Fatalf("reserve 1 failed: %v", err)
	}
	if l1.SeqNum != 15 || l1.RelPath != "migrations/00015_add_users.sql" {
		t.Fatalf("unexpected first lease: %+v", l1)
	}

	l2, err := sa.ReserveNext(ctx, "/repo", "sql", "sess-b", "add_roles", "migrations/%05d_%s.sql", time.Minute)
	if err != nil {
		t.Fatalf("reserve 2 failed: %v", err)
	}
	if l2.SeqNum != 16 || l2.RelPath != "migrations/00016_add_roles.sql" {
		t.Fatalf("expected 00016 when 00015 taken, got %+v", l2)
	}

	// Concurrent allocation test: 20 goroutines must receive 20 unique sequential numbers.
	const n = 20
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		seen = make(map[int]bool, n)
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			l, err := sa.ReserveNext(ctx, "/repo", "sql", "sess-r", "m", "migrations", time.Minute)
			if err != nil {
				t.Errorf("concurrent reserve %d failed: %v", idx, err)
				return
			}
			mu.Lock()
			if seen[l.SeqNum] {
				t.Errorf("duplicate sequence allocated: %d", l.SeqNum)
			}
			seen[l.SeqNum] = true
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	if len(seen) != n {
		t.Fatalf("expected %d unique sequences, got %d", n, len(seen))
	}
}

func TestGeneratorGuardAndRegenCache(t *testing.T) {
	cfg := GeneratorConfig{
		GeneratedGlobs: []string{"**/*.pb.go", "gen/**"},
	}
	if !IsGeneratedOutput("api/v1/user.pb.go", cfg) || !IsGeneratedOutput("gen/sql/models.go", cfg) {
		t.Fatal("expected generated outputs to match")
	}
	if IsGeneratedOutput("internal/service/user.go", cfg) {
		t.Fatal("non-generated file should not match")
	}

	immutableCases := []string{
		"Makefile",
		"scripts/gen_openapi.sh",
		"tools/gen/cmd/main.go",
		"go.mod",
		"go.sum",
		"package.json",
		"pnpm-lock.yaml",
	}
	for _, p := range immutableCases {
		if err := CheckGeneratorMutation([]string{p}, nil, cfg); !errors.Is(err, ErrUntrustedGeneratorMutation) {
			t.Fatalf("expected ErrUntrustedGeneratorMutation for %q, got %v", p, err)
		}
	}

	diff := []byte("diff --git a/foo.go b/foo.go\n--- a/foo.go\n+++ b/foo.go\n@@ -1,2 +1,3 @@\n package foo\n+//go:generate mockgen -source=foo.go\n")
	if err := CheckGeneratorMutation([]string{"foo.go"}, diff, cfg); !errors.Is(err, ErrUntrustedGeneratorMutation) {
		t.Fatalf("expected ErrUntrustedGeneratorMutation for //go:generate diff, got %v", err)
	}

	if err := CheckGeneratorMutation([]string{"internal/api/routes.go"}, []byte("+// normal comment\n"), cfg); err != nil {
		t.Fatalf("expected clean check, got %v", err)
	}

	rules := []RegenRule{
		{RuleID: "proto", TriggerGlobs: []string{"proto/**/*.proto"}, OutputGlobs: []string{"**/*.pb.go"}},
		{RuleID: "sqlc", TriggerGlobs: []string{"db/queries/*.sql"}, OutputGlobs: []string{"internal/db/*.go"}},
	}
	m1, err := BuildDeferredRegenManifest("/repo", "abc123", []string{"proto/v1/a.proto", "README.md"}, rules)
	if err != nil {
		t.Fatalf("manifest failed: %v", err)
	}
	m2, err := BuildDeferredRegenManifest("/repo", "abc123", []string{"README.md", "proto/v1/a.proto"}, rules)
	if err != nil {
		t.Fatalf("manifest 2 failed: %v", err)
	}
	if len(m1.TriggeredRuleIDs) != 1 || m1.TriggeredRuleIDs[0] != "proto" {
		t.Fatalf("unexpected triggered rules: %+v", m1.TriggeredRuleIDs)
	}
	if m1.TriggerTreeHash != m2.TriggerTreeHash {
		t.Fatal("expected deterministic TriggerTreeHash")
	}

	cache := NewRegenCache()
	cache.Put("proto", m1.TriggerTreeHash, "tree-oid-999")
	if got, ok := cache.Get("proto", m1.TriggerTreeHash); !ok || got != "tree-oid-999" {
		t.Fatalf("cache miss or wrong value: %q %v", got, ok)
	}
}
