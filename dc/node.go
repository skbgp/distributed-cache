package dc

import (
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
)

// Node is one cache server: an in-memory map plus a tiny HTTP API.
// Deliberately dumb: a node knows nothing about the ring, replication or its
// peers. All the distributed logic lives in the client.
type Node struct {
	Addr string

	mu sync.RWMutex
	m  map[string]string

	ln   net.Listener
	srv  *http.Server
	down bool // set by Pause() to fake a crash in tests
}

func NewNode() *Node { return &Node{m: map[string]string{}} }

// Start listens on addr ("127.0.0.1:0" picks a free port) and serves until
// Stop. Node.Addr holds the real address afterwards.
func (n *Node) Start(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	n.ln, n.Addr = ln, ln.Addr().String()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", n.health)
	mux.HandleFunc("/kv/", n.kv)
	n.srv = &http.Server{Handler: mux}
	go n.srv.Serve(ln)
	return nil
}

func (n *Node) health(w http.ResponseWriter, r *http.Request) {
	if n.paused() {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ok"))
}

func (n *Node) kv(w http.ResponseWriter, r *http.Request) {
	if n.paused() {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" {
		http.Error(w, "no key", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		n.mu.RLock()
		v, ok := n.m[key]
		n.mu.RUnlock()
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		io.WriteString(w, v)
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		n.mu.Lock()
		n.m[key] = string(body)
		n.mu.Unlock()
	case http.MethodDelete:
		n.mu.Lock()
		delete(n.m, key)
		n.mu.Unlock()
	default:
		http.Error(w, "bad method", http.StatusMethodNotAllowed)
	}
}

// Pause makes the node reject every request while staying bound to its port,
// which is how tests simulate a crashed peer.
func (n *Node) Pause(v bool) {
	n.mu.Lock()
	n.down = v
	n.mu.Unlock()
}

func (n *Node) paused() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.down
}

// Len reports how many keys this node holds; used to show replication and
// key distribution across the cluster.
func (n *Node) Len() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return len(n.m)
}

func (n *Node) Stop() {
	if n.srv != nil {
		n.srv.Close()
	}
}
