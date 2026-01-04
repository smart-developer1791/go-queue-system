package main

import (
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"sync"
	"time"
)

// Ticket represents a queue ticket
type Ticket struct {
	Number    int       `json:"number"`
	CreatedAt time.Time `json:"created_at"`
	Status    string    `json:"status"` // waiting, serving, completed
}

// Counter represents a service counter
type Counter struct {
	ID            int     `json:"id"`
	Name          string  `json:"name"`
	CurrentTicket *Ticket `json:"current_ticket"`
	IsOpen        bool    `json:"is_open"`
}

// QueueState represents the entire queue state
type QueueState struct {
	Waiting       []Ticket  `json:"waiting"`
	Counters      []Counter `json:"counters"`
	LastNumber    int       `json:"last_number"`
	TotalServed   int       `json:"total_served"`
	AvgServeTime  float64   `json:"avg_serve_time"` // in seconds
}

// SSE client
type Client struct {
	id     string
	events chan []byte
}

// Queue manager
type QueueManager struct {
	mu           sync.RWMutex
	state        QueueState
	clients      map[string]*Client
	clientsMu    sync.RWMutex
	serveTimes   []time.Duration
}

var manager *QueueManager
var tmpl *template.Template

func NewQueueManager() *QueueManager {
	return &QueueManager{
		state: QueueState{
			Waiting: []Ticket{},
			Counters: []Counter{
				{ID: 1, Name: "Counter A", IsOpen: true},
				{ID: 2, Name: "Counter B", IsOpen: true},
				{ID: 3, Name: "Counter C", IsOpen: false},
			},
			LastNumber:  0,
			TotalServed: 0,
		},
		clients:    make(map[string]*Client),
		serveTimes: []time.Duration{},
	}
}

func (qm *QueueManager) GetTicket() Ticket {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	qm.state.LastNumber++
	ticket := Ticket{
		Number:    qm.state.LastNumber,
		CreatedAt: time.Now(),
		Status:    "waiting",
	}
	qm.state.Waiting = append(qm.state.Waiting, ticket)

	go qm.broadcast()
	return ticket
}

func (qm *QueueManager) CallNext(counterID int) (*Ticket, error) {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	// Find counter
	var counter *Counter
	for i := range qm.state.Counters {
		if qm.state.Counters[i].ID == counterID {
			counter = &qm.state.Counters[i]
			break
		}
	}

	if counter == nil {
		return nil, fmt.Errorf("counter not found")
	}

	if !counter.IsOpen {
		return nil, fmt.Errorf("counter is closed")
	}

	// Complete current ticket if exists
	if counter.CurrentTicket != nil {
		serveTime := time.Since(counter.CurrentTicket.CreatedAt)
		qm.serveTimes = append(qm.serveTimes, serveTime)
		qm.state.TotalServed++
		qm.updateAvgServeTime()
	}

	// Get next from queue
	if len(qm.state.Waiting) == 0 {
		counter.CurrentTicket = nil
		go qm.broadcast()
		return nil, nil
	}

	ticket := qm.state.Waiting[0]
	ticket.Status = "serving"
	qm.state.Waiting = qm.state.Waiting[1:]
	counter.CurrentTicket = &ticket

	go qm.broadcast()
	return &ticket, nil
}

func (qm *QueueManager) ToggleCounter(counterID int) error {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	for i := range qm.state.Counters {
		if qm.state.Counters[i].ID == counterID {
			qm.state.Counters[i].IsOpen = !qm.state.Counters[i].IsOpen
			if !qm.state.Counters[i].IsOpen {
				qm.state.Counters[i].CurrentTicket = nil
			}
			go qm.broadcast()
			return nil
		}
	}
	return fmt.Errorf("counter not found")
}

func (qm *QueueManager) CancelTicket(number int) error {
	qm.mu.Lock()
	defer qm.mu.Unlock()

	for i, t := range qm.state.Waiting {
		if t.Number == number {
			qm.state.Waiting = append(qm.state.Waiting[:i], qm.state.Waiting[i+1:]...)
			go qm.broadcast()
			return nil
		}
	}
	return fmt.Errorf("ticket not found")
}

func (qm *QueueManager) updateAvgServeTime() {
	if len(qm.serveTimes) == 0 {
		return
	}
	
	// Keep only last 20 serve times
	if len(qm.serveTimes) > 20 {
		qm.serveTimes = qm.serveTimes[len(qm.serveTimes)-20:]
	}

	var total time.Duration
	for _, t := range qm.serveTimes {
		total += t
	}
	qm.state.AvgServeTime = total.Seconds() / float64(len(qm.serveTimes))
}

func (qm *QueueManager) GetState() QueueState {
	qm.mu.RLock()
	defer qm.mu.RUnlock()
	return qm.state
}

func (qm *QueueManager) AddClient(client *Client) {
	qm.clientsMu.Lock()
	defer qm.clientsMu.Unlock()
	qm.clients[client.id] = client
	log.Printf("Client connected: %s (total: %d)", client.id, len(qm.clients))
}

func (qm *QueueManager) RemoveClient(clientID string) {
	qm.clientsMu.Lock()
	defer qm.clientsMu.Unlock()
	if client, ok := qm.clients[clientID]; ok {
		close(client.events)
		delete(qm.clients, clientID)
	}
	log.Printf("Client disconnected: %s (total: %d)", clientID, len(qm.clients))
}

func (qm *QueueManager) broadcast() {
	qm.clientsMu.RLock()
	defer qm.clientsMu.RUnlock()

	state := qm.GetState()
	data, _ := json.Marshal(state)

	for _, client := range qm.clients {
		select {
		case client.events <- data:
		default:
			// Client buffer full, skip
		}
	}
}

// HTTP Handlers

func handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	tmpl.Execute(w, nil)
}

func handleSSE(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	clientID := fmt.Sprintf("%d", time.Now().UnixNano())
	client := &Client{
		id:     clientID,
		events: make(chan []byte, 10),
	}

	manager.AddClient(client)
	defer manager.RemoveClient(clientID)

	// Send initial state
	state := manager.GetState()
	data, _ := json.Marshal(state)
	fmt.Fprintf(w, "data: %s\n\n", data)
	w.(http.Flusher).Flush()

	// Stream updates
	for {
		select {
		case <-r.Context().Done():
			return
		case data := <-client.events:
			fmt.Fprintf(w, "data: %s\n\n", data)
			w.(http.Flusher).Flush()
		}
	}
}

func handleGetTicket(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	ticket := manager.GetTicket()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(ticket)
}

func handleCallNext(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		CounterID int `json:"counter_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	ticket, err := manager.CallNext(req.CounterID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"ticket": ticket,
	})
}

func handleToggleCounter(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		CounterID int `json:"counter_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if err := manager.ToggleCounter(req.CounterID); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func handleCancelTicket(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Number int `json:"number"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if err := manager.CancelTicket(req.Number); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func handleReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	manager.mu.Lock()
	manager.state.Waiting = []Ticket{}
	manager.state.LastNumber = 0
	manager.state.TotalServed = 0
	manager.state.AvgServeTime = 0
	manager.serveTimes = []time.Duration{}
	for i := range manager.state.Counters {
		manager.state.Counters[i].CurrentTicket = nil
	}
	manager.mu.Unlock()

	go manager.broadcast()
	w.WriteHeader(http.StatusOK)
}

func main() {
	var err error
	tmpl, err = template.ParseFiles("templates/index.html")
	if err != nil {
		log.Fatal(err)
	}

	manager = NewQueueManager()

	http.HandleFunc("/", handleIndex)
	http.HandleFunc("/events", handleSSE)
	http.HandleFunc("/api/ticket", handleGetTicket)
	http.HandleFunc("/api/call-next", handleCallNext)
	http.HandleFunc("/api/toggle-counter", handleToggleCounter)
	http.HandleFunc("/api/cancel", handleCancelTicket)
	http.HandleFunc("/api/reset", handleReset)

	log.Println("🎫 Queue System running at http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
