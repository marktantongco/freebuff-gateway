package websocket

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	ws "github.com/gorilla/websocket"
)

// MessageType identifies the type of WebSocket message.
type MessageType string

const (
	MsgTypeHealth     MessageType = "health"
	MsgTypeAlert      MessageType = "alert"
	MsgTypeMetrics    MessageType = "metrics"
	MsgTypeSession    MessageType = "session"
	MsgTypeConfig      MessageType = "config"
	MsgTypeRateLimits  MessageType = "ratelimits"
	MsgTypeAnalytics   MessageType = "analytics"
	MsgTypeWSStatus    MessageType = "ws_status"
	MsgTypePing        MessageType = "ping"
	MsgTypePong        MessageType = "pong"
	MsgTypeSubscribe   MessageType = "subscribe"
	MsgTypeUnsubscribe MessageType = "unsubscribe"
)

// Message is a WebSocket message envelope.
type Message struct {
	Type      MessageType     `json:"type"`
	Data      json.RawMessage `json:"data"`
	Timestamp int64           `json:"timestamp"`
}

// ClientInfo is the public metadata for a connected client.
type ClientInfo struct {
	ID          string       `json:"id"`
	Topics      []string     `json:"topics"`
	ConnectedAt time.Time    `json:"connected_at"`
	RemoteAddr  string       `json:"remote_addr"`
}

// Client represents a single WebSocket connection.
type Client struct {
	hub        *Hub
	conn       *ws.Conn
	send       chan []byte
	id         string
	topics     map[MessageType]bool
	connectedAt time.Time
	remoteAddr  string
	mu         sync.Mutex
}

// WSStatusSnapshot is the enriched WebSocket status payload.
type WSStatusSnapshot struct {
	ConnectedClients int          `json:"connected_clients"`
	PeakClients      int          `json:"peak_clients"`
	TotalConnected   int          `json:"total_connected"`
	TotalMessages    int64        `json:"total_messages"`
	Topics           []TopicInfo  `json:"topics"`
	Clients          []ClientInfo `json:"clients"`
}

// TopicInfo describes one topic's subscriber count.
type TopicInfo struct {
	Name       string `json:"name"`
	Subscribers int  `json:"subscribers"`
}

// Hub manages all WebSocket clients and broadcasts.
type Hub struct {
	clients      map[*Client]bool
	broadcast    chan []byte
	register     chan *Client
	unregister   chan *Client
	mu           sync.RWMutex
	ctx          context.Context
	cancel       context.CancelFunc
	peakClients  int
	totalConn    int
	totalMsgs    int64
}

// NewHub creates a new WebSocket hub.
func NewHub() *Hub {
	ctx, cancel := context.WithCancel(context.Background())
	return &Hub{
		clients:    make(map[*Client]bool),
		broadcast:  make(chan []byte, 256),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		ctx:        ctx,
		cancel:     cancel,
	}
}

// Run starts the hub's event loop.
func (h *Hub) Run() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case client := <-h.register:
			h.mu.Lock()
			h.clients[client] = true
			h.totalConn++
			if len(h.clients) > h.peakClients {
				h.peakClients = len(h.clients)
			}
			h.mu.Unlock()
			log.Printf("ws: client connected id=%s addr=%s (total: %d)", client.id, client.remoteAddr, h.ClientCount())

		case client := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.send)
			}
			h.mu.Unlock()
			log.Printf("ws: client disconnected id=%s (total: %d)", client.id, h.ClientCount())

		case message := <-h.broadcast:
			h.mu.RLock()
			for client := range h.clients {
				select {
				case client.send <- message:
				default:
					// Client buffer full, disconnect
					h.mu.RUnlock()
					h.mu.Lock()
					delete(h.clients, client)
					close(client.send)
					h.mu.Unlock()
					h.mu.RLock()
				}
			}
			h.mu.RUnlock()

		case <-ticker.C:
			// Send periodic ping
			ping, _ := json.Marshal(Message{
				Type:      MsgTypePing,
				Timestamp: time.Now().UnixMilli(),
			})
			h.broadcast <- ping

		case <-h.ctx.Done():
			return
		}
	}
}

// Stop shuts down the hub.
func (h *Hub) Stop() {
	h.cancel()
}

// Broadcast sends a message to all subscribed clients.
func (h *Hub) Broadcast(msgType MessageType, data interface{}) {
	rawData, err := json.Marshal(data)
	if err != nil {
		log.Printf("ws: marshal error: %v", err)
		return
	}

	msg := Message{
		Type:      msgType,
		Data:      rawData,
		Timestamp: time.Now().UnixMilli(),
	}

	msgBytes, err := json.Marshal(msg)
	if err != nil {
		log.Printf("ws: marshal message: %v", err)
		return
	}

	h.AddMessageCount(1)
	h.broadcast <- msgBytes
}

// BroadcastToTopic sends a message to clients subscribed to a specific topic.
func (h *Hub) BroadcastToTopic(topic MessageType, data interface{}) {
	rawData, err := json.Marshal(data)
	if err != nil {
		log.Printf("ws: marshal error: %v", err)
		return
	}

	msg := Message{
		Type:      topic,
		Data:      rawData,
		Timestamp: time.Now().UnixMilli(),
	}

	msgBytes, err := json.Marshal(msg)
	if err != nil {
		return
	}

	h.mu.RLock()
	defer h.mu.RUnlock()

	for client := range h.clients {
		client.mu.Lock()
		subscribed := client.topics[topic] || len(client.topics) == 0
		client.mu.Unlock()

		if subscribed {
			select {
			case client.send <- msgBytes:
			default:
			}
		}
	}
}

// ClientCount returns the number of connected clients.
func (h *Hub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// GetClientInfo returns metadata for all connected clients.
func (h *Hub) GetClientInfo() []ClientInfo {
	h.mu.RLock()
	defer h.mu.RUnlock()
	infos := make([]ClientInfo, 0, len(h.clients))
	for c := range h.clients {
		c.mu.Lock()
		topics := make([]string, 0, len(c.topics))
		for t := range c.topics {
			topics = append(topics, string(t))
		}
		c.mu.Unlock()
		infos = append(infos, ClientInfo{
			ID:          c.id,
			Topics:      topics,
			ConnectedAt: c.connectedAt,
			RemoteAddr:  c.remoteAddr,
		})
	}
	return infos
}

// GetTopicSubscriberCount returns the number of clients subscribed to each topic.
func (h *Hub) GetTopicSubscriberCount() map[string]int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	counts := make(map[string]int)
	for c := range h.clients {
		c.mu.Lock()
		if len(c.topics) == 0 {
			// Subscribes to all topics
			counts["all"]++
		} else {
			for t := range c.topics {
				counts[string(t)]++
			}
		}
		c.mu.Unlock()
	}
	return counts
}

// GetStatusSnapshot returns a full snapshot of WebSocket status.
func (h *Hub) GetStatusSnapshot() WSStatusSnapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()

	snapshot := WSStatusSnapshot{
		ConnectedClients: len(h.clients),
		PeakClients:      h.peakClients,
		TotalConnected:   h.totalConn,
		Clients:          make([]ClientInfo, 0, len(h.clients)),
	}

	// Topic counts
	topicCounts := make(map[string]int)
	for c := range h.clients {
		c.mu.Lock()
		topics := make([]string, 0, len(c.topics))
		if len(c.topics) == 0 {
			topics = append(topics, "all")
			topicCounts["all"]++
		} else {
			for t := range c.topics {
				topicCounts[string(t)]++
				topics = append(topics, string(t))
			}
		}
		c.mu.Unlock()
		snapshot.Clients = append(snapshot.Clients, ClientInfo{
			ID:          c.id,
			Topics:      topics,
			ConnectedAt: c.connectedAt,
			RemoteAddr:  c.remoteAddr,
		})
	}

	snapshot.Topics = make([]TopicInfo, 0, len(topicCounts))
	for name, count := range topicCounts {
		snapshot.Topics = append(snapshot.Topics, TopicInfo{Name: name, Subscribers: count})
	}

	return snapshot
}

// AddMessageCount increments the total message counter.
func (h *Hub) AddMessageCount(n int64) {
	h.mu.Lock()
	h.totalMsgs += n
	h.mu.Unlock()
}

// TotalMessages returns the total messages broadcast.
func (h *Hub) TotalMessages() int64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.totalMsgs
}

// RegisterClient adds a client to the hub.
func (h *Hub) RegisterClient(client *Client) {
	h.register <- client
}

// UnregisterClient removes a client from the hub.
func (h *Hub) UnregisterClient(client *Client) {
	h.unregister <- client
}

// WritePump pumps messages from the hub to the WebSocket connection.
func (c *Client) WritePump() {
	ticker := time.NewTicker(54 * time.Second)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if !ok {
				c.conn.WriteMessage(ws.CloseMessage, []byte{})
				return
			}

			w, err := c.conn.NextWriter(ws.TextMessage)
			if err != nil {
				return
			}
			w.Write(message)

			// Drain queued messages into current write
			n := len(c.send)
			for i := 0; i < n; i++ {
				w.Write([]byte("\n"))
				w.Write(<-c.send)
			}

			if err := w.Close(); err != nil {
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.conn.WriteMessage(ws.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// ReadPump pumps messages from the WebSocket connection to the hub.
func (c *Client) ReadPump() {
	defer func() {
		c.hub.UnregisterClient(c)
		c.conn.Close()
	}()

	c.conn.SetReadLimit(512)
	c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			if ws.IsUnexpectedCloseError(err, ws.CloseGoingAway, ws.CloseAbnormalClosure) {
				log.Printf("ws: read error: %v", err)
			}
			return
		}

		// Parse incoming message
		var msg Message
		if err := json.Unmarshal(message, &msg); err != nil {
			continue
		}

		switch msg.Type {
		case MsgTypePong:
			// Response to our ping
		case MsgTypeSubscribe:
			var topics []MessageType
			if err := json.Unmarshal(msg.Data, &topics); err == nil {
				c.mu.Lock()
				for _, t := range topics {
					c.topics[t] = true
				}
				c.mu.Unlock()
			}
		case MsgTypeUnsubscribe:
			var topics []MessageType
			if err := json.Unmarshal(msg.Data, &topics); err == nil {
				c.mu.Lock()
				for _, t := range topics {
					delete(c.topics, t)
				}
				c.mu.Unlock()
			}
		}
	}
}

// SetTopics sets the topics this client subscribes to.
func (c *Client) SetTopics(topics []MessageType) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.topics = make(map[MessageType]bool)
	for _, t := range topics {
		c.topics[t] = true
	}
}
