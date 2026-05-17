package broker

import (
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"sort"
	"time"
)

type StatsSnapshot struct {
	UptimeSeconds int64 `json:"uptime_seconds"`
	Connections   int64 `json:"connections"`
	Messages      int64 `json:"messages"`
	Subscriptions int64 `json:"subscriptions"`
	Dropped       int64 `json:"dropped"`
	Retries       int64 `json:"retries"`
	Denied        int64 `json:"denied"`
	Connected     int   `json:"connected"`
	Sessions      int   `json:"sessions"`
	Retained      int   `json:"retained"`
	Inflight      int   `json:"inflight"`
	AdminActions  bool  `json:"admin_actions"`
	TLSEnabled    bool  `json:"tls_enabled"`
	AuthEnabled   bool  `json:"auth_enabled"`
}

type ClientSnapshot struct {
	ClientID      string          `json:"client_id"`
	Username      string          `json:"username,omitempty"`
	RemoteAddr    string          `json:"remote_addr,omitempty"`
	CleanSession  bool            `json:"clean_session"`
	Connected     bool            `json:"connected"`
	KeepAlive     uint16          `json:"keep_alive"`
	LastPacket    time.Time       `json:"last_packet"`
	Subscriptions map[string]byte `json:"subscriptions"`
	InflightIn    int             `json:"inflight_in"`
	InflightOut   int             `json:"inflight_out"`
	Queued        int             `json:"queued"`
}

type RetainedSnapshot struct {
	Topic     string    `json:"topic"`
	QoS       byte      `json:"qos"`
	Size      int       `json:"size"`
	Payload   string    `json:"payload"`
	UpdatedAt time.Time `json:"updated_at"`
}

type RecentEventSnapshot struct {
	Type     string    `json:"type"`
	ClientID string    `json:"client_id,omitempty"`
	Topic    string    `json:"topic,omitempty"`
	Action   string    `json:"action,omitempty"`
	QoS      byte      `json:"qos,omitempty"`
	Retain   bool      `json:"retain,omitempty"`
	Time     time.Time `json:"time"`
	Message  string    `json:"message,omitempty"`
}

func (b *Broker) StartDashboard() {
	if b.config.DashboardAddr == "" {
		return
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/dashboard", b.handleDashboard)
	mux.HandleFunc("/api/stats", b.handleStats)
	mux.HandleFunc("/api/clients", b.handleClients)
	mux.HandleFunc("/api/topics", b.handleTopics)
	mux.HandleFunc("/api/retained", b.handleRetained)
	mux.HandleFunc("/api/recent", b.handleRecent)
	mux.HandleFunc("/api/events", b.handleEvents)
	go func() {
		log.Printf("Dashboard listening on %s", b.config.DashboardAddr)
		if err := http.ListenAndServe(b.config.DashboardAddr, mux); err != nil {
			log.Printf("dashboard stopped: %v", err)
		}
	}()
}

func (b *Broker) SnapshotStats() StatsSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	connected := 0
	inflight := 0
	for _, session := range b.sessions {
		if session.ConnectedClient != nil {
			connected++
		}
		inflight += len(session.InFlightIn) + len(session.InFlightOut)
	}
	return StatsSnapshot{
		UptimeSeconds: int64(time.Since(b.startedAt).Seconds()),
		Connections:   b.metrics.Connections.Load(),
		Messages:      b.metrics.Messages.Load(),
		Subscriptions: b.metrics.Subscriptions.Load(),
		Dropped:       b.metrics.Dropped.Load(),
		Retries:       b.metrics.Retries.Load(),
		Denied:        b.metrics.Denied.Load(),
		Connected:     connected,
		Sessions:      len(b.sessions),
		Retained:      len(b.retained),
		Inflight:      inflight,
		AdminActions:  b.config.AdminActions,
		TLSEnabled:    b.config.TLSAddr != "",
		AuthEnabled:   len(b.config.Users) > 0,
	}
}

func (b *Broker) SnapshotClients() []ClientSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]ClientSnapshot, 0, len(b.sessions))
	for _, session := range b.sessions {
		subs := map[string]byte{}
		for filter, sub := range session.Subscriptions {
			subs[filter] = sub.QoS
		}
		snap := ClientSnapshot{
			ClientID:      session.ClientID,
			CleanSession:  session.CleanSession,
			Connected:     session.ConnectedClient != nil,
			KeepAlive:     session.KeepAlive,
			Subscriptions: subs,
			InflightIn:    len(session.InFlightIn),
			InflightOut:   len(session.InFlightOut),
			Queued:        len(session.Queue),
		}
		if session.ConnectedClient != nil {
			snap.Username = session.ConnectedClient.Username
			snap.RemoteAddr = session.ConnectedClient.Conn.RemoteAddr().String()
			snap.LastPacket = session.ConnectedClient.LastPacket
		}
		out = append(out, snap)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ClientID < out[j].ClientID })
	return out
}

func (b *Broker) SnapshotRetained() []RetainedSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]RetainedSnapshot, 0, len(b.retained))
	for _, msg := range b.retained {
		payload := string(msg.Payload)
		if len(payload) > 120 {
			payload = payload[:120] + "..."
		}
		out = append(out, RetainedSnapshot{
			Topic: msg.Topic, QoS: msg.QoS, Size: len(msg.Payload), Payload: payload, UpdatedAt: msg.UpdatedAt,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Topic < out[j].Topic })
	return out
}

func (b *Broker) handleDashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = dashboardTemplate.Execute(w, nil)
}

func (b *Broker) writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func (b *Broker) handleStats(w http.ResponseWriter, r *http.Request) {
	b.writeJSON(w, b.SnapshotStats())
}

func (b *Broker) handleClients(w http.ResponseWriter, r *http.Request) {
	b.writeJSON(w, b.SnapshotClients())
}

func (b *Broker) handleTopics(w http.ResponseWriter, r *http.Request) {
	b.writeJSON(w, b.subs.Snapshot())
}

func (b *Broker) handleRetained(w http.ResponseWriter, r *http.Request) {
	b.writeJSON(w, b.SnapshotRetained())
}

func (b *Broker) handleRecent(w http.ResponseWriter, r *http.Request) {
	recent := b.SnapshotRecent()
	out := make([]RecentEventSnapshot, 0, len(recent))
	for _, event := range recent {
		out = append(out, RecentEventSnapshot{
			Type: event.Type, ClientID: event.ClientID, Topic: event.Topic, Action: event.Action,
			QoS: event.QoS, Retain: event.Retain, Time: event.Time, Message: event.Message,
		})
	}
	b.writeJSON(w, out)
}

func (b *Broker) handleEvents(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "stream unsupported", http.StatusInternalServerError)
		return
	}
	ch := b.events.Subscribe()
	defer b.events.Unsubscribe(ch)
	for {
		select {
		case <-r.Context().Done():
			return
		case event := <-ch:
			data, _ := json.Marshal(event)
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		}
	}
}

var dashboardTemplate = template.Must(template.New("dashboard").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>GoldMQ Dashboard</title>
<style>
:root{color-scheme:dark;--bg:#090b0f;--panel:#11161d;--panel2:#151d27;--line:#26313f;--text:#e8edf2;--muted:#8c9baa;--ok:#38d996;--warn:#ffcc66;--bad:#ff6b6b;--blue:#6bbcff}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(circle at 20% 0,#182232 0,#090b0f 38%);font:14px/1.45 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;color:var(--text)}
header{height:64px;display:flex;align-items:center;justify-content:space-between;padding:0 24px;border-bottom:1px solid var(--line);background:#0b0f15cc;backdrop-filter:blur(12px);position:sticky;top:0;z-index:2}
h1{font-size:20px;margin:0;letter-spacing:0}.mark{color:#ffd166}.grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;padding:18px 24px}.card{background:linear-gradient(180deg,var(--panel2),var(--panel));border:1px solid var(--line);border-radius:8px;padding:14px;min-height:86px}.metric{font-size:28px;font-weight:800}.label{color:var(--muted);font-size:12px;text-transform:uppercase}.wrap{display:grid;grid-template-columns:1.4fr .9fr;gap:14px;padding:0 24px 24px}
section{background:#0d1218;border:1px solid var(--line);border-radius:8px;overflow:hidden}h2{font-size:14px;margin:0;padding:12px 14px;border-bottom:1px solid var(--line);background:#121922}
table{width:100%;border-collapse:collapse}td,th{padding:9px 12px;border-bottom:1px solid #1d2632;text-align:left;vertical-align:top}th{color:var(--muted);font-size:12px}.chip{display:inline-flex;align-items:center;border:1px solid var(--line);border-radius:999px;padding:2px 8px;margin:2px;background:#101821}.ok{color:var(--ok)}.warn{color:var(--warn)}.bad{color:var(--bad)}.events{height:360px;overflow:auto;padding:10px 12px}.event{border-bottom:1px solid #1d2632;padding:6px 0;color:#cbd6e0}.topic{color:var(--blue)}@media(max-width:900px){.grid,.wrap{grid-template-columns:1fr}.grid{padding:12px}.wrap{padding:0 12px 12px}header{padding:0 14px}}
</style>
</head>
<body>
<header><h1><span class="mark">Gold</span>MQ Operator Console</h1><div id="status" class="chip">connecting</div></header>
<main>
<div class="grid" id="metrics"></div>
<div class="wrap">
<section><h2>Clients</h2><table><thead><tr><th>Client</th><th>State</th><th>KeepAlive</th><th>Subscriptions</th><th>Inflight</th></tr></thead><tbody id="clients"></tbody></table></section>
<section><h2>Live Traffic</h2><div class="events" id="events"></div></section>
<section><h2>Recent Activity</h2><div class="events" id="recent"></div></section>
<section><h2>Retained</h2><table><thead><tr><th>Topic</th><th>QoS</th><th>Bytes</th></tr></thead><tbody id="retained"></tbody></table></section>
<section><h2>Topics</h2><div class="events" id="topics"></div></section>
</div>
</main>
<script>
const $=id=>document.getElementById(id);function chip(v,c=''){return '<span class="chip '+c+'">'+v+'</span>'}
async function refresh(){const [s,c,r,t,h]=await Promise.all([fetch('/api/stats').then(r=>r.json()),fetch('/api/clients').then(r=>r.json()),fetch('/api/retained').then(r=>r.json()),fetch('/api/topics').then(r=>r.json()),fetch('/api/recent').then(r=>r.json())]);
$('metrics').innerHTML=[['Connected',s.connected],['Sessions',s.sessions],['Messages',s.messages],['Retained',s.retained],['Inflight',s.inflight],['Dropped',s.dropped],['Denied',s.denied],['Uptime',s.uptime_seconds+'s']].map(x=>'<div class="card"><div class="label">'+x[0]+'</div><div class="metric">'+x[1]+'</div></div>').join('');
$('clients').innerHTML=(c||[]).map(x=>'<tr><td>'+(x.client_id||'(auto)')+'</td><td>'+chip(x.connected?'online':'offline',x.connected?'ok':'warn')+' '+chip(x.clean_session?'clean':'persistent')+'</td><td>'+x.keep_alive+'</td><td>'+Object.keys(x.subscriptions||{}).map(k=>chip(k+' q'+x.subscriptions[k])).join('')+'</td><td>'+x.inflight_in+'/'+x.inflight_out+' q:'+x.queued+'</td></tr>').join('');
$('retained').innerHTML=(r||[]).map(x=>'<tr><td class="topic">'+x.topic+'</td><td>'+x.qos+'</td><td>'+x.size+'</td></tr>').join('');
$('recent').innerHTML=(h||[]).slice().reverse().map(x=>'<div class="event">'+new Date(x.time).toLocaleTimeString()+' '+chip(x.type)+' <span class="topic">'+(x.topic||'')+'</span> '+(x.client_id||'')+' '+(x.message||'')+'</div>').join('');
$('topics').innerHTML=(t||[]).map(x=>'<div class="event"><span class="topic">'+x.filter+'</span> '+Object.keys(x.subscribers||{}).map(id=>chip(id+' q'+x.subscribers[id])).join('')+'</div>').join('');}
setInterval(refresh,2000);refresh();const es=new EventSource('/api/events');es.onopen=()=>{$('status').textContent='live'};es.onmessage=e=>{const ev=JSON.parse(e.data);const row=document.createElement('div');row.className='event';row.innerHTML=new Date(ev.time).toLocaleTimeString()+' '+chip(ev.type)+' <span class="topic">'+(ev.topic||'')+'</span> '+(ev.client_id||'');$('events').prepend(row)};es.onerror=()=>{$('status').textContent='reconnecting'};
</script></body></html>`))
