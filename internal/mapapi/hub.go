package mapapi

import (
	"encoding/json"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Jason-Omondi/fleet-stream/internal/live"
)

// client is one connection's outgoing queue. Only the hub sends on and closes it; closed means the
// client was dropped as too slow.
type client struct {
	send chan []byte
}

// Hub fans one Redis subscription out to every browser. It runs in one goroutine, so needs no locks.
type Hub struct {
	Interval  time.Duration // how often coalesced positions are sent
	ClientBuf int           // frames a client may have queued before it is dropped
	Log       *slog.Logger

	register   chan *client
	unregister chan *client
	done       chan struct{} // closed when Run returns
	clients    map[*client]struct{}
	latest     map[string]pending // newest position per vehicle since the last frame
	alerts     []json.RawMessage  // every alert since the last frame, in arrival order
}

type pending struct {
	raw        json.RawMessage
	recordedAt time.Time
}

// NewHub returns a hub; call Run to start it.
func NewHub(interval time.Duration, clientBuf int, log *slog.Logger) *Hub {
	return &Hub{
		Interval: interval, ClientBuf: clientBuf, Log: log,
		register: make(chan *client), unregister: make(chan *client), done: make(chan struct{}),
		clients: map[*client]struct{}{}, latest: map[string]pending{},
	}
}

// Register adds a client; every message handled afterwards reaches it. Register before reading the
// snapshot so nothing published in between is lost. Returns nil once the hub has stopped.
func (h *Hub) Register() *client {
	c := &client{send: make(chan []byte, h.ClientBuf)}
	select {
	case h.register <- c:
		return c
	case <-h.done:
		return nil
	}
}

// Unregister removes a client that disconnected.
func (h *Hub) Unregister(c *client) {
	select {
	case h.unregister <- c:
	case <-h.done:
	}
}

type frame struct {
	Type     string            `json:"type"`
	SentAt   string            `json:"sent_at"`
	Vehicles []json.RawMessage `json:"vehicles,omitempty"`
	Alerts   []json.RawMessage `json:"alerts,omitempty"`
}

// Run handles messages from msgs until it is closed. stop ends it too.
func (h *Hub) Run(msgs <-chan *redis.Message, stop <-chan struct{}) {
	defer close(h.done)
	tick := time.NewTicker(h.Interval)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			h.closeAll()
			return
		case c := <-h.register:
			h.clients[c] = struct{}{}
			clientsGauge.Set(float64(len(h.clients)))
		case c := <-h.unregister:
			h.remove(c)
		case m, ok := <-msgs:
			if !ok {
				h.closeAll()
				return
			}
			h.handle(m)
		case <-tick.C:
			h.flushAlerts()
			h.flushPositions()
		}
	}
}

func (h *Hub) handle(m *redis.Message) {
	switch m.Channel {
	case live.PositionsChannel:
		var p struct {
			ID         string `json:"id"`
			RecordedAt string `json:"recorded_at"`
		}
		if err := json.Unmarshal([]byte(m.Payload), &p); err != nil || p.ID == "" {
			h.Log.Warn("bad position message", "err", err)
			return
		}
		at, err := time.Parse(time.RFC3339Nano, p.RecordedAt)
		if err != nil {
			h.Log.Warn("bad position timestamp", "err", err)
			return
		}
		if cur, ok := h.latest[p.ID]; !ok || at.After(cur.recordedAt) {
			h.latest[p.ID] = pending{raw: json.RawMessage(m.Payload), recordedAt: at}
		}
	case live.AlertsChannel:
		// Batched into the next frame: one frame per alert let a burst fill a healthy client's queue.
		h.alerts = append(h.alerts, json.RawMessage(m.Payload))
	}
}

func (h *Hub) flushAlerts() {
	if len(h.alerts) == 0 {
		return
	}
	h.broadcast(frame{Type: "alerts", SentAt: live.FormatTime(time.Now()), Alerts: h.alerts})
	h.alerts = nil
}

func (h *Hub) flushPositions() {
	if len(h.latest) == 0 {
		return
	}
	now := time.Now()
	f := frame{Type: "positions", SentAt: live.FormatTime(now), Vehicles: make([]json.RawMessage, 0, len(h.latest))}
	for id, p := range h.latest {
		f.Vehicles = append(f.Vehicles, p.raw)
		pingToSend.Observe(now.Sub(p.recordedAt).Seconds())
		delete(h.latest, id)
	}
	h.broadcast(f)
}

// broadcast encodes a frame once and queues it for every client without blocking. A client with a full
// queue is dropped and resyncs on reconnect, so one slow browser can't stall the others.
func (h *Hub) broadcast(f frame) {
	if len(h.clients) == 0 {
		return
	}
	data, err := json.Marshal(f)
	if err != nil {
		h.Log.Error("encoding frame", "err", err)
		return
	}
	for c := range h.clients {
		select {
		case c.send <- data:
			framesSent.Inc()
		default:
			h.remove(c)
			clientsDropped.Inc()
			h.Log.Info("dropped a slow client", "queued", h.ClientBuf)
		}
	}
}

func (h *Hub) remove(c *client) {
	if _, ok := h.clients[c]; ok {
		delete(h.clients, c)
		close(c.send)
		clientsGauge.Set(float64(len(h.clients)))
	}
}

func (h *Hub) closeAll() {
	for c := range h.clients {
		h.remove(c)
	}
}
