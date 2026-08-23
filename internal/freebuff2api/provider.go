package freebuff2api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// Config holds the freebuff2api provider configuration.
type Config struct {
	Enabled         bool     `json:"enabled"`
	UpstreamBaseURL string   `json:"upstream_base_url"`
	AuthTokens      []string `json:"auth_tokens"`
	RequestTimeout  string   `json:"request_timeout"`
	UserAgent       string   `json:"user_agent"`
	ListenPort      string   `json:"listen_port"`
}

// DefaultConfig returns a sensible default configuration.
func DefaultConfig() Config {
	return Config{
		Enabled:         true,
		UpstreamBaseURL: "https://www.codebuff.com",
		RequestTimeout:  "15m",
		UserAgent:       "freebuff-cli/0.0.135",
		ListenPort:      ":8080",
	}
}

// Provider is the Freebuff2API free-tier provider integrated into the gateway.
type Provider struct {
	cfg          Config
	logger       *log.Logger
	client       *http.Client
	tokenPool    *TokenPool
	sessionCache *SessionCache
	modelReg     *ModelRegistry
	mu           sync.Mutex
	runIDs       map[string]string
	started      time.Time
}

// NewProvider creates a new Freebuff2API provider.
func NewProvider(cfg Config, logger *log.Logger) *Provider {
	timeout := 15 * time.Minute
	if cfg.RequestTimeout != "" {
		if d, err := time.ParseDuration(cfg.RequestTimeout); err == nil {
			timeout = d
		}
	}

	p := &Provider{
		cfg:          cfg,
		logger:       logger,
		client:       &http.Client{Timeout: timeout},
		tokenPool:    NewTokenPool(cfg.AuthTokens),
		sessionCache: NewSessionCache(),
		modelReg:     NewModelRegistry(&http.Client{Timeout: 30 * time.Second}, logger),
		runIDs:       make(map[string]string),
		started:      time.Now(),
	}

	return p
}

// Start begins background tasks (model registry refresh).
func (p *Provider) Start(ctx context.Context) {
	if len(p.cfg.AuthTokens) == 0 {
		p.logger.Printf("freebuff2api: disabled (no auth tokens configured)")
		return
	}
	p.modelReg.Start(ctx)
	p.logger.Printf("freebuff2api: started with %d tokens, upstream=%s", len(p.cfg.AuthTokens), p.cfg.UpstreamBaseURL)
}

// Stop shuts down background tasks.
func (p *Provider) Stop() {
	p.modelReg.Stop()
}

// Handler returns an http.Handler for /v1/chat/completions.
func (p *Provider) Handler() http.HandlerFunc {
	return p.handleChatCompletions
}

// ModelsHandler returns an http.Handler for listing available models.
func (p *Provider) ModelsHandler() http.HandlerFunc {
	return p.handleListModels
}

// StatusHandler returns an http.Handler for provider status.
func (p *Provider) StatusHandler() http.HandlerFunc {
	return p.handleStatus
}

// IsEnabled returns whether the provider has tokens configured.
func (p *Provider) IsEnabled() bool {
	return len(p.cfg.AuthTokens) > 0
}

// handleChatCompletions proxies OpenAI-compatible chat requests through Freebuff free-tier.
func (p *Provider) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		p.writeError(w, http.StatusMethodNotAllowed, "method not allowed", "invalid_request_error")
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		p.writeError(w, http.StatusBadRequest, "failed to read request body", "invalid_request_error")
		return
	}

	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		p.writeError(w, http.StatusBadRequest, "request body must be valid JSON", "invalid_request_error")
		return
	}

	model, _ := payload["model"].(string)
	model = strings.TrimSpace(model)
	if model == "" {
		p.writeError(w, http.StatusBadRequest, "model is required", "invalid_request_error")
		return
	}

	p.proxyRequest(w, r, payload, model)
}

// proxyRequest handles a chat completions request by routing through Freebuff free-tier.
func (p *Provider) proxyRequest(w http.ResponseWriter, r *http.Request, payload map[string]any, model string) {
	start := time.Now()

	token := p.tokenPool.Next()
	if token == "" {
		p.writeError(w, http.StatusServiceUnavailable, "no free-tier tokens configured", "server_error")
		return
	}

	// Determine agent for the requested model
	agentID := "base2-free"
	if resolvedAgent, ok := p.modelReg.AgentForModel(model); ok {
		agentID = resolvedAgent
	}

	// Start run
	runID, err := p.startRun(r.Context(), token, agentID)
	if err != nil {
		p.logger.Printf("freebuff2api: startRun failed for token %s: %v", maskToken(token), err)
		p.writeError(w, http.StatusBadGateway, "failed to start agent run", "server_error")
		return
	}
	defer p.finishRun(token, runID)

	// Ensure session
	sessionID, err := p.ensureSession(r.Context(), token)
	if err != nil {
		p.logger.Printf("freebuff2api: session failed for token %s: %v", maskToken(token), err)
		p.writeError(w, http.StatusBadGateway, "failed to acquire session", "server_error")
		return
	}

	// Inject metadata
	upstreamBody, err := p.injectMetadata(payload, model, runID, sessionID)
	if err != nil {
		p.writeError(w, http.StatusBadRequest, err.Error(), "invalid_request_error")
		return
	}

	// Forward to upstream
	resp, errBody, err := p.forwardRequest(r.Context(), token, upstreamBody)
	if err != nil {
		p.logger.Printf("freebuff2api: upstream request failed: %v", err)
		p.writeError(w, http.StatusBadGateway, err.Error(), "server_error")
		return
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		defer resp.Body.Close()
		copyResponse(w, resp)
		p.logger.Printf("freebuff2api: request completed in %v (model=%s, status=%d)", time.Since(start).Round(time.Millisecond), model, resp.StatusCode)
		return
	}

	// Check for session invalidation
	if p.isSessionInvalid(resp.StatusCode, errBody) {
		p.sessionCache.Invalidate(token)
		p.writeError(w, http.StatusBadGateway, "session invalidated, retry", "server_error")
		return
	}

	p.writePassthroughError(w, resp.StatusCode, errBody)
}

// startRun creates a new agent run.
func (p *Provider) startRun(ctx context.Context, token, agentID string) (string, error) {
	payload := map[string]any{"action": "START", "agentId": agentID}
	body, _ := json.Marshal(payload)

	resp, err := p.doUpstream(ctx, token, "/api/v1/agent-runs", body)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("start run failed: status %d: %s", resp.StatusCode, string(respBody))
	}

	var parsed struct {
		RunID string `json:"runId"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return "", fmt.Errorf("decode start run: %w", err)
	}
	return strings.TrimSpace(parsed.RunID), nil
}

// finishRun completes an agent run.
func (p *Provider) finishRun(token, runID string) {
	if runID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	payload := map[string]any{
		"action":        "FINISH",
		"runId":         runID,
		"status":        "completed",
		"totalSteps":    1,
		"directCredits": 0,
		"totalCredits":  0,
	}
	body, _ := json.Marshal(payload)

	resp, err := p.doUpstream(ctx, token, "/api/v1/agent-runs", body)
	if err != nil {
		p.logger.Printf("freebuff2api: finishRun failed: %v", err)
		return
	}
	resp.Body.Close()
}

// ensureSession gets or creates a free-tier session.
func (p *Provider) ensureSession(ctx context.Context, token string) (string, error) {
	session := p.sessionCache.GetOrCreate(token)
	if session.IsValid() {
		return session.GetInstanceID(), nil
	}

	state, err := p.createSession(ctx, token)
	if err != nil {
		return "", fmt.Errorf("create session: %w", err)
	}

	switch state.Status {
	case "active":
		id := strings.TrimSpace(state.InstanceID)
		if id == "" {
			return "", fmt.Errorf("session active but missing instanceId")
		}
		expiresAt, _ := time.Parse(time.RFC3339, state.ExpiresAt)
		session.SetActive(id, expiresAt)
		return id, nil
	case "queued":
		return "", fmt.Errorf("session queued, retry later")
	default:
		return "", fmt.Errorf("session status: %s", state.Status)
	}
}

// createSession creates a new free-tier session.
func (p *Provider) createSession(ctx context.Context, token string) (sessionResponse, error) {
	resp, err := p.doUpstream(ctx, token, "/api/v1/freebuff/session", []byte("{}"))
	if err != nil {
		return sessionResponse{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return sessionResponse{Status: "disabled"}, nil
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return sessionResponse{Status: "disabled"}, nil
	}
	if resp.StatusCode == http.StatusConflict {
		return sessionResponse{Status: "disabled"}, nil
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return sessionResponse{}, fmt.Errorf("read session response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return sessionResponse{}, fmt.Errorf("session request failed: status %d: %s", resp.StatusCode, string(respBody))
	}

	var parsed sessionResponse
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return sessionResponse{}, fmt.Errorf("decode session: %w", err)
	}
	return parsed, nil
}

// injectMetadata adds Freebuff-specific metadata to the upstream request.
func (p *Provider) injectMetadata(payload map[string]any, model, runID, sessionID string) ([]byte, error) {
	cloned := cloneMap(payload)
	cloned["model"] = model

	metadata, _ := cloned["codebuff_metadata"].(map[string]any)
	if metadata == nil {
		metadata = make(map[string]any)
	}
	metadata["run_id"] = runID
	metadata["cost_mode"] = "free"
	metadata["client_id"] = fmt.Sprintf("freebuff-gw-%d", time.Now().UnixNano())
	if sessionID != "" {
		metadata["freebuff_instance_id"] = sessionID
	}
	cloned["codebuff_metadata"] = metadata

	return json.Marshal(cloned)
}

// forwardRequest sends a request to the upstream Freebuff API.
func (p *Provider) forwardRequest(ctx context.Context, token string, body []byte) (*http.Response, []byte, error) {
	resp, err := p.doUpstream(ctx, token, "/api/v1/chat/completions", body)
	if err != nil {
		return nil, nil, err
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil, nil
	}

	respBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, respBody, nil
}

// doUpstream sends a POST request to the upstream API.
func (p *Provider) doUpstream(ctx context.Context, token, path string, body []byte) (*http.Response, error) {
	u, err := url.JoinPath(p.cfg.UpstreamBaseURL, path)
	if err != nil {
		return nil, fmt.Errorf("build url: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if p.cfg.UserAgent != "" {
		req.Header.Set("User-Agent", p.cfg.UserAgent)
	}
	req.Header.Set("X-Codebuff-Client", "freebuff")
	req.Header.Set("X-Freebuff-Client", "freebuff")

	return p.client.Do(req)
}

// isSessionInvalid checks if the error indicates a session that needs refresh.
func (p *Provider) isSessionInvalid(statusCode int, body []byte) bool {
	if statusCode < 400 || body == nil {
		return false
	}
	var payload struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return false
	}
	switch payload.Error {
	case "freebuff_update_required", "waiting_room_required", "waiting_room_queued",
		"session_superseded", "session_expired":
		return true
	}
	return false
}

// writeError writes an OpenAI-compatible error response.
func (p *Provider) writeError(w http.ResponseWriter, status int, message, errType string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"message": message, "type": errType},
	})
}

// writePassthroughError forwards upstream errors.
func (p *Provider) writePassthroughError(w http.ResponseWriter, status int, body []byte) {
	msg := strings.TrimSpace(string(body))
	var parsed map[string]any
	if err := json.Unmarshal(body, &parsed); err == nil {
		if e, ok := parsed["error"].(map[string]any); ok {
			if m, ok := e["message"].(string); ok {
				msg = m
			}
		}
	}
	p.writeError(w, status, msg, "upstream_error")
}

// handleListModels returns available models.
func (p *Provider) handleListModels(w http.ResponseWriter, r *http.Request) {
	models := p.modelReg.Models()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data":   models,
	})
}

// handleStatus returns provider status.
func (p *Provider) handleStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"enabled":         p.IsEnabled(),
		"upstream":        p.cfg.UpstreamBaseURL,
		"tokens":          p.tokenPool.Size(),
		"uptime_seconds":  int(time.Since(p.started).Seconds()),
		"models":          p.modelReg.Models(),
		"model_count":     len(p.modelReg.Models()),
		"agent_ids":       p.modelReg.AgentIDs(),
	})
}

// copyResponse copies the upstream response to the client.
func copyResponse(w http.ResponseWriter, resp *http.Response) {
	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 32*1024)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			w.Write(buf[:n])
			if flusher != nil {
				flusher.Flush()
			}
		}
		if err != nil {
			return
		}
	}
}

// maskToken returns a masked version of a token for logging.
func maskToken(token string) string {
	if len(token) <= 8 {
		return "****"
	}
	return token[:4] + "..." + token[len(token)-4:]
}

// ModelRegistry fetches and caches the agent→model mapping.
type ModelRegistry struct {
	client       *http.Client
	logger       *log.Logger
	mu           sync.RWMutex
	agentModels  map[string][]string
	modelToAgent map[string]string
	allModels    []string
	stopCh       chan struct{}
	wg           sync.WaitGroup
}

const freeAgentsURL = "https://raw.githubusercontent.com/CodebuffAI/codebuff/main/common/src/constants/free-agents.ts"
const modelRefreshInterval = 6 * time.Hour

// extraModels provides fallback models always available.
var extraModels = map[string][]string{
	"base2-free-mimo-pro":               {"mimo/mimo-v2.5-pro"},
	"base2-free-mimo":                   {"mimo/mimo-v2.5"},
	"base2-free-minimax-m3":             {"minimax/minimax-m3"},
	"base2-free-deepseek":               {"deepseek/deepseek-v4-pro"},
	"base2-free-deepseek-flash":         {"deepseek/deepseek-v4-flash"},
	"base2-free-glm":                    {"z-ai/glm-5.2"},
	"base2-free-laguna-s-2-1":           {"poolside/laguna-s-2.1"},
	"base2-free-hy3":                    {"tencent/hy3"},
	"base2-free": {
		"mimo/mimo-v2.5", "mimo/mimo-v2.5-pro", "minimax/minimax-m3",
		"deepseek/deepseek-v4-pro", "deepseek/deepseek-v4-flash", "default",
	},
}

func NewModelRegistry(client *http.Client, logger *log.Logger) *ModelRegistry {
	return &ModelRegistry{
		client:       client,
		logger:       logger,
		agentModels:  make(map[string][]string),
		modelToAgent: make(map[string]string),
		stopCh:       make(chan struct{}),
	}
}

func (r *ModelRegistry) Start(ctx context.Context) {
	if err := r.refresh(ctx); err != nil {
		r.logger.Printf("freebuff2api: model fetch failed, using fallback: %v", err)
		r.loadFallback()
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		ticker := time.NewTicker(modelRefreshInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				r.refresh(ctx)
				cancel()
			case <-r.stopCh:
				return
			}
		}
	}()
}

func (r *ModelRegistry) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}

func (r *ModelRegistry) Models() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, len(r.allModels))
	copy(out, r.allModels)
	return out
}

func (r *ModelRegistry) AgentForModel(model string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.modelToAgent[model]
	return a, ok
}

func (r *ModelRegistry) AgentIDs() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ids := make([]string, 0, len(r.agentModels))
	for id := range r.agentModels {
		ids = append(ids, id)
	}
	return ids
}

func (r *ModelRegistry) refresh(ctx context.Context) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, freeAgentsURL, nil)
	req.Header.Set("Accept", "text/plain")

	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	all := parseFreeAgents(string(body))
	if len(all) == 0 {
		return fmt.Errorf("no agents found")
	}

	// Merge extra models
	for agent, models := range extraModels {
		existing, ok := all[agent]
		if !ok {
			all[agent] = models
		} else {
			seen := make(map[string]bool)
			for _, m := range existing {
				seen[m] = true
			}
			for _, m := range models {
				if !seen[m] {
					all[agent] = append(all[agent], m)
				}
			}
		}
	}

	modelToAgent, allModels := buildMapping(all)
	r.mu.Lock()
	r.agentModels = all
	r.modelToAgent = modelToAgent
	r.allModels = allModels
	r.mu.Unlock()

	r.logger.Printf("freebuff2api: models updated: %d agents, %d models", len(all), len(allModels))
	return nil
}

func (r *ModelRegistry) loadFallback() {
	modelToAgent, allModels := buildMapping(extraModels)
	r.mu.Lock()
	r.agentModels = extraModels
	r.modelToAgent = modelToAgent
	r.allModels = allModels
	r.mu.Unlock()
}

func parseFreeAgents(source string) map[string][]string {
	blockRe := regexp.MustCompile(`'([^']+)':\s*new\s+\[[^\]]*\]`)
	modelRe := regexp.MustCompile(`'([^']+)'`)
	result := make(map[string][]string)

	// Try Set pattern
	setRe := regexp.MustCompile(`'([^']+)':\s*new\s+Set\(\[([^\]]*)\]\)`)
	for _, m := range setRe.FindAllStringSubmatch(source, -1) {
		agentID := m[1]
		var models []string
		for _, mm := range modelRe.FindAllStringSubmatch(m[2], -1) {
			if s := strings.TrimSpace(mm[1]); s != "" {
				models = append(models, s)
			}
		}
		if len(models) > 0 {
			result[agentID] = models
		}
	}

	// Fallback: try simple block pattern
	if len(result) == 0 {
		for _, m := range blockRe.FindAllStringSubmatch(source, -1) {
			agentID := m[1]
			var models []string
			for _, mm := range modelRe.FindAllStringSubmatch(m[0], -1) {
				if s := strings.TrimSpace(mm[1]); s != "" && s != agentID {
					models = append(models, s)
				}
			}
			if len(models) > 0 {
				result[agentID] = models
			}
		}
	}

	return result
}

func buildMapping(agentModels map[string][]string) (map[string]string, []string) {
	modelAgents := make(map[string][]string)
	for agent, models := range agentModels {
		for _, m := range models {
			modelAgents[m] = append(modelAgents[m], agent)
		}
	}

	modelToAgent := make(map[string]string)
	allModels := make([]string, 0, len(modelAgents))
	for model, agents := range modelAgents {
		chosen := agents[0]
		for _, a := range agents {
			if a != "base2-free" {
				chosen = a
				break
			}
		}
		modelToAgent[model] = chosen
		allModels = append(allModels, model)
	}
	sort.Strings(allModels)
	return modelToAgent, allModels
}

// TokenPool provides round-robin token selection.
type TokenPool struct {
	mu      sync.Mutex
	tokens  []string
	current int
}

func NewTokenPool(tokens []string) *TokenPool {
	return &TokenPool{tokens: tokens}
}

func (p *TokenPool) Next() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.tokens) == 0 {
		return ""
	}
	t := p.tokens[p.current]
	p.current = (p.current + 1) % len(p.tokens)
	return t
}

func (p *TokenPool) Size() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.tokens)
}

// SessionCache manages free-tier sessions per token.
type SessionCache struct {
	mu       sync.RWMutex
	sessions map[string]*Session
}

func NewSessionCache() *SessionCache {
	return &SessionCache{sessions: make(map[string]*Session)}
}

func (c *SessionCache) GetOrCreate(token string) *Session {
	c.mu.RLock()
	s := c.sessions[token]
	c.mu.RUnlock()
	if s != nil && s.IsValid() {
		return s
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s = c.sessions[token]
	if s != nil && s.IsValid() {
		return s
	}
	s = &Session{}
	c.sessions[token] = s
	return s
}

func (c *SessionCache) Invalidate(token string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s, ok := c.sessions[token]; ok {
		s.Invalidate()
	}
}

// Session tracks a single free-tier session.
type Session struct {
	mu         sync.Mutex
	instanceID string
	expiresAt  time.Time
	active     bool
}

func (s *Session) IsValid() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active || s.instanceID == "" {
		return false
	}
	if s.expiresAt.IsZero() {
		return true
	}
	return time.Now().Before(s.expiresAt.Add(-5 * time.Second))
}

func (s *Session) GetInstanceID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.instanceID
}

func (s *Session) SetActive(id string, expiresAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active = true
	s.instanceID = id
	s.expiresAt = expiresAt
}

func (s *Session) Invalidate() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active = false
	s.instanceID = ""
}

// sessionResponse is the upstream session API response.
type sessionResponse struct {
	Status     string `json:"status"`
	InstanceID string `json:"instanceId"`
	ExpiresAt  string `json:"expiresAt"`
}

// cloneMap deep-copies a map.
func cloneMap(input map[string]any) map[string]any {
	output := make(map[string]any, len(input))
	for k, v := range input {
		switch val := v.(type) {
		case map[string]any:
			output[k] = cloneMap(val)
		case []any:
			output[k] = cloneSlice(val)
		default:
			output[k] = v
		}
	}
	return output
}

func cloneSlice(input []any) []any {
	output := make([]any, len(input))
	for i, v := range input {
		switch val := v.(type) {
		case map[string]any:
			output[i] = cloneMap(val)
		case []any:
			output[i] = cloneSlice(val)
		default:
			output[i] = v
		}
	}
	return output
}
