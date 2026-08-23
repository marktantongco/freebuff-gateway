package freebuff2api

import (
	"log"
	"os"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.UpstreamBaseURL != "https://www.codebuff.com" {
		t.Fatalf("expected upstream URL, got %s", cfg.UpstreamBaseURL)
	}
	if cfg.UserAgent == "" {
		t.Fatal("expected user agent")
	}
}

func TestNewProvider(t *testing.T) {
	logger := log.New(os.Stdout, "[test] ", log.LstdFlags)
	cfg := DefaultConfig()
	cfg.AuthTokens = []string{"token1", "token2"}

	p := NewProvider(cfg, logger)
	if !p.IsEnabled() {
		t.Fatal("expected provider to be enabled")
	}
	if p.tokenPool.Size() != 2 {
		t.Fatalf("expected 2 tokens, got %d", p.tokenPool.Size())
	}
}

func TestProviderDisabled(t *testing.T) {
	logger := log.New(os.Stdout, "[test] ", log.LstdFlags)
	cfg := DefaultConfig()
	cfg.AuthTokens = []string{}

	p := NewProvider(cfg, logger)
	if p.IsEnabled() {
		t.Fatal("expected provider to be disabled")
	}
}

func TestTokenPool(t *testing.T) {
	tp := NewTokenPool([]string{"a", "b", "c"})
	if tp.Size() != 3 {
		t.Fatalf("expected 3 tokens, got %d", tp.Size())
	}

	// Round-robin
	t1 := tp.Next()
	t2 := tp.Next()
	t3 := tp.Next()
	t4 := tp.Next()

	if t1 != "a" || t2 != "b" || t3 != "c" || t4 != "a" {
		t.Fatalf("unexpected round-robin: %s, %s, %s, %s", t1, t2, t3, t4)
	}
}

func TestTokenPoolEmpty(t *testing.T) {
	tp := NewTokenPool([]string{})
	if tp.Next() != "" {
		t.Fatal("expected empty token from empty pool")
	}
	if tp.Size() != 0 {
		t.Fatal("expected 0 size")
	}
}

func TestSessionCache(t *testing.T) {
	cache := NewSessionCache()

	s := cache.GetOrCreate("tok1")
	if s.IsValid() {
		t.Fatal("new session should not be valid")
	}

	s.SetActive("instance-1", testTime())
	if !s.IsValid() {
		t.Fatal("session should be valid after SetActive")
	}
	if s.GetInstanceID() != "instance-1" {
		t.Fatalf("expected instance-1, got %s", s.GetInstanceID())
	}

	cache.Invalidate("tok1")
	if s.IsValid() {
		t.Fatal("session should be invalid after Invalidate")
	}
}

func TestSessionCacheConcurrent(t *testing.T) {
	cache := NewSessionCache()
	done := make(chan bool, 100)

	for i := 0; i < 50; i++ {
		go func() {
			s := cache.GetOrCreate("tok")
			s.SetActive("inst", testTime())
			_ = s.IsValid()
			done <- true
		}()
	}

	for i := 0; i < 50; i++ {
		<-done
	}
}

func TestModelRegistryFallback(t *testing.T) {
	logger := log.New(os.Stdout, "[test] ", log.LstdFlags)
	reg := NewModelRegistry(nil, logger)
	reg.loadFallback()

	models := reg.Models()
	if len(models) == 0 {
		t.Fatal("expected fallback models")
	}

	agent, ok := reg.AgentForModel("mimo/mimo-v2.5")
	if !ok || agent == "" {
		t.Fatal("expected agent for mimo model")
	}

	ids := reg.AgentIDs()
	if len(ids) == 0 {
		t.Fatal("expected agent IDs")
	}
}

func TestParseFreeAgents(t *testing.T) {
	source := `
		'base2-free': new Set(['mimo/mimo-v2.5', 'deepseek/deepseek-v4-pro']),
		'base2-free-deepseek': new Set(['deepseek/deepseek-v4-pro']),
	`
	result := parseFreeAgents(source)
	if len(result) < 2 {
		t.Fatalf("expected at least 2 agents, got %d", len(result))
	}
	if len(result["base2-free"]) != 2 {
		t.Fatalf("expected 2 models for base2-free, got %d", len(result["base2-free"]))
	}
}

func TestCloneMap(t *testing.T) {
	original := map[string]any{
		"key1": "value1",
		"nested": map[string]any{
			"inner": "value2",
		},
		"list": []any{"a", "b"},
	}

	cloned := cloneMap(original)
	cloned["key1"] = "changed"
	cloned["nested"].(map[string]any)["inner"] = "changed"

	if original["key1"] != "value1" {
		t.Fatal("clone affected original string")
	}
	if original["nested"].(map[string]any)["inner"] != "value2" {
		t.Fatal("clone affected original nested map")
	}
}

func TestMaskToken(t *testing.T) {
	if maskToken("abcdefgh1234") != "abcd...1234" {
		t.Fatalf("unexpected mask: %s", maskToken("abcdefgh1234"))
	}
	if maskToken("short") != "****" {
		t.Fatalf("expected **** for short token, got %s", maskToken("short"))
	}
	if maskToken("12345678") != "****" {
		t.Fatalf("expected **** for 8-char token, got %s", maskToken("12345678"))
	}
}

func TestBuildMapping(t *testing.T) {
	agents := map[string][]string{
		"base2-free":           {"mimo/mimo-v2.5", "default"},
		"base2-free-deepseek":  {"deepseek/deepseek-v4-pro"},
	}

	modelToAgent, allModels := buildMapping(agents)
	if len(allModels) != 3 {
		t.Fatalf("expected 3 models, got %d", len(allModels))
	}

	// deepseek should NOT map to base2-free
	agent := modelToAgent["deepseek/deepseek-v4-pro"]
	if agent == "base2-free" {
		t.Fatal("deepseek should not map to base2-free")
	}

	// mimo should map to base2-free
	agent = modelToAgent["mimo/mimo-v2.5"]
	if agent == "" {
		t.Fatal("mimo should have an agent")
	}
}

func testTime() time.Time {
	return time.Now().Add(1 * time.Hour)
}
