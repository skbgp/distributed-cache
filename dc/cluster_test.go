package dc

import (
	"fmt"
	"testing"
	"time"
)

// startCluster brings up n nodes on random free ports and a client over them.
func startCluster(t *testing.T, n, rf int) ([]*Node, *Client) {
	t.Helper()
	var nodes []*Node
	var addrs []string
	for i := 0; i < n; i++ {
		nd := NewNode()
		if err := nd.Start("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, nd)
		addrs = append(addrs, nd.Addr)
	}
	c := NewClient(addrs, rf, 150)
	t.Cleanup(func() {
		c.Close()
		for _, nd := range nodes {
			nd.Stop()
		}
	})
	return nodes, c
}

func TestPutGetAcrossCluster(t *testing.T) {
	_, c := startCluster(t, 4, 3)
	for i := 0; i < 100; i++ {
		if err := c.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 100; i++ {
		v, err := c.Get(fmt.Sprintf("k%d", i))
		if err != nil || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("k%d = %q, %v", i, v, err)
		}
	}
	if _, err := c.Get("missing"); err != ErrNotFound {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

// with rf=3, every key should physically exist on 3 different nodes, so the
// total keys stored across the cluster is 3x the number of distinct keys.
func TestReplicationFactor(t *testing.T) {
	nodes, c := startCluster(t, 4, 3)
	const n = 300
	for i := 0; i < n; i++ {
		if err := c.Put(fmt.Sprintf("k%d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	total := 0
	for _, nd := range nodes {
		total += nd.Len()
	}
	if total != n*3 {
		t.Fatalf("total stored = %d, want %d (rf=3)", total, n*3)
	}
	t.Logf("per-node key counts: %d %d %d %d", nodes[0].Len(), nodes[1].Len(), nodes[2].Len(), nodes[3].Len())
}

// the real test: kill a node and the data must still be readable from the
// surviving replicas, and the client must notice the node is dead.
func TestSurvivesNodeFailure(t *testing.T) {
	nodes, c := startCluster(t, 4, 3)
	for i := 0; i < 200; i++ {
		if err := c.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}

	nodes[1].Pause(true) // simulate a crash
	c.StartHeartbeats(20 * time.Millisecond)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && len(c.Dead()) == 0 {
		time.Sleep(20 * time.Millisecond)
	}
	if d := c.Dead(); len(d) != 1 || d[0] != nodes[1].Addr {
		t.Fatalf("expected %s marked dead, got %v", nodes[1].Addr, d)
	}

	for i := 0; i < 200; i++ {
		v, err := c.Get(fmt.Sprintf("k%d", i))
		if err != nil || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("after failure k%d = %q, %v", i, v, err)
		}
	}

	// writes keep working too: quorum is 2 of 3, and the dead replica is
	// replaced by the next live node on the ring.
	if err := c.Put("after-crash", "ok"); err != nil {
		t.Fatalf("write during failure: %v", err)
	}
	if v, err := c.Get("after-crash"); err != nil || v != "ok" {
		t.Fatalf("read back = %q, %v", v, err)
	}
}

// a recovered node must be brought back into rotation by the heartbeat loop.
func TestNodeRecovers(t *testing.T) {
	nodes, c := startCluster(t, 3, 2)
	c.StartHeartbeats(20 * time.Millisecond)

	nodes[0].Pause(true)
	waitFor(t, 3*time.Second, func() bool { return len(c.Dead()) == 1 })

	nodes[0].Pause(false)
	waitFor(t, 3*time.Second, func() bool { return len(c.Dead()) == 0 })
}

func waitFor(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}
