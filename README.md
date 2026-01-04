# 🎫 Queue System — Real-Time Service Management in Go

A lightweight **real-time electronic queue management system** written entirely in Go.  
Queue updates, ticket calls, counter status changes, and statistics are streamed instantly to all connected clients using **Server-Sent Events (SSE)** — no WebSockets, no databases, no external services.

![Go](https://img.shields.io/badge/Go-1.21-00ADD8?style=for-the-badge&logo=go&logoColor=white)
![SSE](https://img.shields.io/badge/Server--Sent_Events-Real--Time-blue?style=for-the-badge)
![Tailwind CSS](https://img.shields.io/badge/Tailwind_CSS-CDN-38B2AC?style=for-the-badge&logo=tailwind-css&logoColor=white)
![Render](https://img.shields.io/badge/Render-Deployed-46E3B7?style=for-the-badge&logo=render&logoColor=white)

This project demonstrates how to build a **production-style real-time queue system** in Go using only the standard library.  
All tickets, counters, and statistics are **managed fully in-memory** and synchronized across clients in real time.

---

## 🚀 Features

- Real-time queue updates powered by Server-Sent Events (SSE)
- Instant synchronization across all connected clients
- Ticket issuing and cancellation
- Multiple service counters with open/close control
- Call-next logic per counter
- Live queue position tracking
- Average service time calculation
- Toast notifications and sound alerts
- Live connection status indicator
- Thread-safe queue engine (mutex-protected)
- Modern, responsive Tailwind CSS UI
- Zero external Go dependencies
- No database, no message broker, no frameworks

---

## 🧱 Tech Stack

- **Go 1.21+**
- Standard library only (`net/http`, `sync`, `time`, etc.)
- **Server-Sent Events (SSE)** for real-time updates
- Tailwind CSS (via CDN)
- Vanilla JavaScript frontend
- In-memory application state

Pure Go backend.  
Pure browser-native frontend.

---

## 📂 Project Structure

```
go-queue-system/
├── main.go                 # Go server, queue manager, SSE hub
├── templates/
│   └── index.html          # Tailwind UI + vanilla JS
├── render.yaml             # Render deployment configuration
├── go.mod
├── .gitignore
└── README.md
```

Clear separation between backend logic and frontend presentation.

---

## ▶️ Run Locally

```bash
go run .
```

Open your browser:

```
http://localhost:8080
```

Multiple browser tabs will stay perfectly synchronized in real time.

---

## 🌐 HTTP API

### `GET /`
Serves the queue UI.

### `GET /events`
Server-Sent Events stream broadcasting the full queue state in real time.

### `POST /api/ticket`
Create a new ticket.

**Response**
```json
{
  "number": 12,
  "created_at": "2026-01-04T12:00:00Z",
  "status": "waiting"
}
```

### `POST /api/call-next`
Call the next ticket for a counter.

```json
{
  "counter_id": 1
}
```

### `POST /api/toggle-counter`
Open or close a service counter.

```json
{
  "counter_id": 2
}
```

### `POST /api/cancel`
Cancel a waiting ticket.

```json
{
  "number": 5
}
```

### `POST /api/reset`
Reset the entire queue and statistics.

---

## ⚠️ Note About cURL and Server-Sent Events (SSE)

When using `curl` with Server-Sent Events, output is **buffered by default**.  
This means events will not appear immediately and may only be printed after the connection closes.

To receive SSE events in real time, **disable output buffering** using the `-N` (`--no-buffer`) flag:

```bash
curl -N http://localhost:8080/events
```

Without disabling buffering, Server-Sent Events will not stream properly in `curl`.

> Browsers handle SSE correctly by default via the native `EventSource` API.

---

## 📡 Real-Time Architecture

- Clients connect using browser-native `EventSource`
- Each client receives live state updates from `/events`
- Queue state is managed centrally in memory
- All updates are broadcast instantly to all clients
- Slow clients are skipped to avoid blocking
- Automatic cleanup on client disconnect
- Fully thread-safe using `sync.RWMutex`

This architecture is ideal for read-heavy real-time dashboards.

---

## 🧠 Queue Logic

- Tickets are served in FIFO order
- Each counter serves one ticket at a time
- Service time statistics are calculated automatically
- Only the last 20 service times are used for averaging
- All validation and state transitions happen server-side

Clients cannot desynchronize the queue.

---

## ☁️ Deployment (Render)

The project is ready for one-click deployment on **Render** using the included `render.yaml`.

```yaml
services:
  - type: web
    name: go-queue-system
    env: go
    plan: free
    buildCommand: |
      if [ ! -f go.mod ]; then
        go mod init queue-system
      fi
      go mod tidy
      go build -o queue-system .
    startCommand: ./queue-system
```

---

## 💡 Use Cases

- Electronic queues for banks or clinics
- Service desk management
- Government or municipal offices
- Learning real-time systems in Go
- Demonstrating SSE as a WebSocket alternative
- Teaching concurrency and state management

---

## 🔮 Ideas for Improvement

- Persistent storage (PostgreSQL / Redis)
- Authentication and roles (admin / operator)
- Counter-specific service metrics
- Ticket priority support
- Admin-only controls
- WebSocket support (optional)
- Docker support
- Horizontal scaling with pub/sub

---

## 🚀 Deploy in 10 Seconds

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy)
