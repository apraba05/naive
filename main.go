package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Policy struct {
	AgentID       string  `json:"agent_id"`
	SpendCapUSD   float64 `json:"spend_cap_usd"`
	PrimaryModel  string  `json:"primary_model"`
	FallbackModel string  `json:"fallback_model"`
}

type AuditEvent struct {
	ID        int64   `json:"id"`
	Time      string  `json:"time"`
	AgentID   string  `json:"agent_id"`
	Model     string  `json:"model"`
	Cost      float64 `json:"cost"`
	LatencyMS int64   `json:"latency_ms"`
	Outcome   string  `json:"outcome"`
	Route     string  `json:"route"`
	Message   string  `json:"message"`
}

type State struct {
	mu          sync.Mutex
	Policy      Policy       `json:"policy"`
	Spend       float64      `json:"spend"`
	PrimaryDown bool         `json:"primary_down"`
	BaseLatency int          `json:"base_latency_ms"`
	InFlight    int          `json:"in_flight"`
	Allowed     int          `json:"allowed"`
	Denied      int          `json:"denied"`
	Fallbacks   int          `json:"fallbacks"`
	Events      []AuditEvent `json:"events"`
	nextID      int64
	subscribers map[chan []byte]struct{}
}

type ConfigRequest struct {
	PrimaryDown *bool    `json:"primary_down"`
	BaseLatency *int     `json:"base_latency_ms"`
	SpendCap    *float64 `json:"spend_cap_usd"`
	Reset       bool     `json:"reset"`
}

var state = &State{subscribers: make(map[chan []byte]struct{})}

func main() {
	state.Policy = loadPolicy("agent-policy.yaml")
	state.BaseLatency = 420
	seedDemo()

	http.HandleFunc("/", serveIndex)
	http.HandleFunc("/api/state", handleState)
	http.HandleFunc("/api/events", handleEvents)
	http.HandleFunc("/api/request", handleRequest)
	http.HandleFunc("/api/config", handleConfig)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8000"
	}
	log.Printf(`{"event":"gateway_started","port":%q,"agent_id":%q}`, port, state.Policy.AgentID)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

func loadPolicy(path string) Policy {
	p := Policy{
		AgentID: "support-copilot-prod", SpendCapUSD: 1.00,
		PrimaryModel: "anthropic.claude-3-5-sonnet", FallbackModel: "amazon.nova-lite",
	}
	file, err := os.Open(path)
	if err != nil {
		log.Printf("policy warning: %v; using built-in defaults", err)
		return p
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		parts := strings.SplitN(scanner.Text(), ":", 2)
		if len(parts) != 2 {
			continue
		}
		key, value := strings.TrimSpace(parts[0]), strings.Trim(strings.TrimSpace(parts[1]), `"'`)
		switch key {
		case "agent_id":
			p.AgentID = value
		case "spend_cap_usd":
			if n, err := strconv.ParseFloat(value, 64); err == nil {
				p.SpendCapUSD = n
			}
		case "primary_model":
			p.PrimaryModel = value
		case "fallback_model":
			p.FallbackModel = value
		}
	}
	return p
}

func seedDemo() {
	now := time.Now()
	state.Events = []AuditEvent{
		{4, now.Add(-7 * time.Second).Format("15:04:05"), state.Policy.AgentID, state.Policy.PrimaryModel, .086, 465, "allowed", "primary", "Response drafted"},
		{3, now.Add(-18 * time.Second).Format("15:04:05"), state.Policy.AgentID, state.Policy.FallbackModel, .031, 812, "allowed", "fallback", "Primary timed out → recovered"},
		{2, now.Add(-31 * time.Second).Format("15:04:05"), state.Policy.AgentID, state.Policy.PrimaryModel, .074, 401, "allowed", "primary", "Ticket classified"},
		{1, now.Add(-42 * time.Second).Format("15:04:05"), state.Policy.AgentID, state.Policy.PrimaryModel, .082, 438, "allowed", "primary", "Customer summary generated"},
	}
	state.nextID = 4
	state.Spend = .273
	state.Allowed = 4
	state.Fallbacks = 1
}

func serveIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	http.ServeFile(w, r, "index.html")
}

func handleState(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeSnapshot(w)
}

func handleEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	ch := make(chan []byte, 8)
	state.mu.Lock()
	state.subscribers[ch] = struct{}{}
	state.mu.Unlock()
	defer func() {
		state.mu.Lock()
		delete(state.subscribers, ch)
		state.mu.Unlock()
	}()
	fmt.Fprintf(w, "data: %s\n\n", snapshot())
	flusher.Flush()
	for {
		select {
		case data := <-ch:
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func handleRequest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	state.mu.Lock()
	if state.Spend+.095 > state.Policy.SpendCapUSD {
		state.Denied++
		event := newEventLocked("policy-engine", 0, 2, "denied", "blocked", "402 spend cap exceeded")
		state.mu.Unlock()
		publish()
		auditLog(event)
		writeJSONStatus(w, event, http.StatusPaymentRequired)
		return
	}
	state.InFlight++
	primaryDown := state.PrimaryDown
	latency := state.BaseLatency
	state.mu.Unlock()
	publish()

	start := time.Now()
	jitter := rand.Intn(140) - 30
	time.Sleep(time.Duration(max(80, latency+jitter)) * time.Millisecond)

	state.mu.Lock()
	model, route, message, cost := state.Policy.PrimaryModel, "primary", "Primary model completed", .07+rand.Float64()*.025
	if primaryDown {
		state.mu.Unlock()
		publish()
		time.Sleep(time.Duration(max(100, latency/2)) * time.Millisecond)
		state.mu.Lock()
		model, route, message, cost = state.Policy.FallbackModel, "fallback", "Primary timeout → fallback recovered", .025+rand.Float64()*.015
		state.Fallbacks++
	}
	state.InFlight--
	state.Spend += cost
	state.Allowed++
	event := newEventLocked(model, cost, time.Since(start).Milliseconds(), "allowed", route, message)
	state.mu.Unlock()
	publish()
	auditLog(event)
	writeJSON(w, event)
}

func handleConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req ConfigRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	state.mu.Lock()
	if req.PrimaryDown != nil {
		state.PrimaryDown = *req.PrimaryDown
	}
	if req.BaseLatency != nil {
		state.BaseLatency = min(1500, max(100, *req.BaseLatency))
	}
	if req.SpendCap != nil {
		state.Policy.SpendCapUSD = min(5, max(.05, *req.SpendCap))
	}
	if req.Reset {
		state.Spend, state.Allowed, state.Denied, state.Fallbacks = 0, 0, 0, 0
		state.Events = nil
	}
	state.mu.Unlock()
	publish()
	writeSnapshot(w)
}

func newEventLocked(model string, cost float64, latency int64, outcome, route, message string) AuditEvent {
	state.nextID++
	event := AuditEvent{state.nextID, time.Now().Format("15:04:05"), state.Policy.AgentID, model, cost, latency, outcome, route, message}
	state.Events = append([]AuditEvent{event}, state.Events...)
	if len(state.Events) > 24 {
		state.Events = state.Events[:24]
	}
	return event
}

func snapshot() []byte {
	state.mu.Lock()
	defer state.mu.Unlock()
	data, _ := json.Marshal(state)
	return data
}

func publish() {
	data := snapshot()
	state.mu.Lock()
	defer state.mu.Unlock()
	for ch := range state.subscribers {
		select {
		case ch <- data:
		default:
		}
	}
}

func auditLog(event AuditEvent) {
	data, _ := json.Marshal(event)
	fmt.Println(string(data))
}

func writeJSON(w http.ResponseWriter, value any) {
	writeJSONStatus(w, value, http.StatusOK)
}

func writeSnapshot(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Write(snapshot())
}

func writeJSONStatus(w http.ResponseWriter, value any, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}
