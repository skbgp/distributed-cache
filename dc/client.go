package dc

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const deadAfter = 3 // consecutive failed heartbeats before we declare a node dead

var ErrNotFound = errors.New("not found")

// Client is the smart half of the system. It owns the ring, picks replicas,
// writes to RF nodes, reads from whichever replica answers first, and runs a
// heartbeat loop so dead nodes stop receiving traffic.
type Client struct {
	ring *Ring
	rf   int // replication factor: how many nodes hold each key
	w    int // write quorum: acks needed before a Put is considered done

	mu     sync.RWMutex
	misses map[string]int // node -> consecutive failed heartbeats

	hc   *http.Client
	stop chan struct{}
	wg   sync.WaitGroup
}

// NewClient builds a client over the given node addresses. rf is how many
// copies of each key we keep; the write quorum is a majority of rf.
func NewClient(nodes []string, rf, vnodes int) *Client {
	r := NewRing(vnodes)
	for _, n := range nodes {
		r.Add(n)
	}
	return &Client{
		ring:   r,
		rf:     rf,
		w:      rf/2 + 1,
		misses: map[string]int{},
		hc:     newHTTPClient(),
		stop:   make(chan struct{}),
	}
}

// newHTTPClient pools connections per node. Go's default transport keeps only
// 2 idle connections per host, so under real concurrency every extra request
// opens a fresh socket that then sits in TIME_WAIT. Under enough load the OS
// runs out of ephemeral ports ("can't assign requested address"). Raising the
// idle pool lets keep-alive connections be reused instead.
func newHTTPClient() *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 512
	tr.MaxIdleConnsPerHost = 256
	tr.IdleConnTimeout = 30 * time.Second
	return &http.Client{Timeout: 2 * time.Second, Transport: tr}
}

func (c *Client) alive(node string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.misses[node] < deadAfter
}

// replicas picks the live nodes responsible for key. Because Lookup skips
// nodes we think are dead, a failed node's share is absorbed by the next nodes
// clockwise instead of the key becoming unavailable.
func (c *Client) replicas(key string) []string {
	return c.ring.Lookup(key, c.rf, c.alive)
}

// Put writes to every live replica in parallel and succeeds once w of them
// ack. Waiting for a quorum rather than all replicas means one slow or dead
// node cannot block the write.
func (c *Client) Put(key, val string) error {
	nodes := c.replicas(key)
	if len(nodes) == 0 {
		return errors.New("no live nodes")
	}
	acks := make(chan bool, len(nodes))
	for _, n := range nodes {
		go func(n string) { acks <- c.send(http.MethodPut, n, key, val) == nil }(n)
	}
	got := 0
	for range nodes {
		if <-acks {
			got++
		}
	}
	if got < c.w {
		return fmt.Errorf("only %d/%d acks, need %d", got, len(nodes), c.w)
	}
	return nil
}

// Get tries replicas in ring order and returns the first hit. Replicas hold
// identical data here, so one successful answer is enough.
func (c *Client) Get(key string) (string, error) {
	nodes := c.replicas(key)
	if len(nodes) == 0 {
		return "", errors.New("no live nodes")
	}
	for _, n := range nodes {
		v, err := c.fetch(n, key)
		if err == nil {
			return v, nil
		}
		if errors.Is(err, ErrNotFound) {
			return "", ErrNotFound
		}
		c.markMiss(n) // node unreachable: count it against its health
	}
	return "", errors.New("all replicas failed")
}

func (c *Client) Delete(key string) error {
	nodes := c.replicas(key)
	for _, n := range nodes {
		c.send(http.MethodDelete, n, key, "")
	}
	return nil
}

func (c *Client) send(method, node, key, body string) error {
	req, err := http.NewRequest(method, c.url(node, key), strings.NewReader(body))
	if err != nil {
		return err
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		c.markMiss(node)
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	c.markOK(node)
	return nil
}

func (c *Client) fetch(node, key string) (string, error) {
	resp, err := c.hc.Get(c.url(node, key))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return "", ErrNotFound
	}
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("status %d", resp.StatusCode)
	}
	c.markOK(node)
	return string(body), nil
}

func (c *Client) url(node, key string) string { return "http://" + node + "/kv/" + key }

// StartHeartbeats polls /health on every node. A node needs deadAfter
// consecutive failures to be declared dead, so one dropped packet doesn't
// evict a healthy node; one success brings it straight back.
func (c *Client) StartHeartbeats(every time.Duration) {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-c.stop:
				return
			case <-t.C:
				c.probeAll()
			}
		}
	}()
}

func (c *Client) probeAll() {
	var wg sync.WaitGroup
	for _, n := range c.ring.Nodes() {
		wg.Add(1)
		go func(n string) {
			defer wg.Done()
			resp, err := c.hc.Get("http://" + n + "/health")
			if err != nil || resp.StatusCode != 200 {
				if resp != nil {
					resp.Body.Close()
				}
				c.markMiss(n)
				return
			}
			resp.Body.Close()
			c.markOK(n)
		}(n)
	}
	wg.Wait()
}

func (c *Client) markMiss(node string) {
	c.mu.Lock()
	c.misses[node]++
	c.mu.Unlock()
}

func (c *Client) markOK(node string) {
	c.mu.Lock()
	c.misses[node] = 0
	c.mu.Unlock()
}

// Dead lists nodes currently considered down, for the CLI status command.
func (c *Client) Dead() []string {
	var out []string
	for _, n := range c.ring.Nodes() {
		if !c.alive(n) {
			out = append(out, n)
		}
	}
	return out
}

// AddNode grows the cluster. Only the keys that now hash to the new node move;
// everything else stays put, which is the point of consistent hashing.
func (c *Client) AddNode(node string) { c.ring.Add(node) }

func (c *Client) Close() {
	close(c.stop)
	c.wg.Wait()
}
