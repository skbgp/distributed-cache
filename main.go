package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"dcache/dc"
)

// Runs a whole cluster inside one process so the demo needs one terminal.
// Nodes still talk over real HTTP on real ports, only the launcher is shared.
func main() {
	const n, rf = 4, 3
	var nodes []*dc.Node
	var addrs []string
	for i := 0; i < n; i++ {
		nd := dc.NewNode()
		if err := nd.Start("127.0.0.1:0"); err != nil {
			panic(err)
		}
		nodes = append(nodes, nd)
		addrs = append(addrs, nd.Addr)
	}
	c := dc.NewClient(addrs, rf, 150)
	c.StartHeartbeats(300 * time.Millisecond)
	defer c.Close()

	fmt.Printf("cluster up: %d nodes, replication factor %d\n", n, rf)
	for i, a := range addrs {
		fmt.Printf("  node %d  %s\n", i, a)
	}
	fmt.Println("cmds: put k v | get k | del k | kill N | revive N | status | exit")

	sc := bufio.NewScanner(os.Stdin)
	fmt.Print("> ")
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		switch {
		case len(f) == 3 && f[0] == "put":
			if err := c.Put(f[1], f[2]); err != nil {
				fmt.Println("error:", err)
			} else {
				fmt.Println("ok")
			}
		case len(f) == 2 && f[0] == "get":
			v, err := c.Get(f[1])
			if err != nil {
				fmt.Println("error:", err)
			} else {
				fmt.Println(v)
			}
		case len(f) == 2 && f[0] == "del":
			c.Delete(f[1])
		case len(f) == 2 && (f[0] == "kill" || f[0] == "revive"):
			i, err := strconv.Atoi(f[1])
			if err != nil || i < 0 || i >= len(nodes) {
				fmt.Println("bad node number")
				break
			}
			nodes[i].Pause(f[0] == "kill")
			fmt.Printf("node %d %sd (heartbeats notice in ~1s)\n", i, f[0])
		case len(f) == 1 && f[0] == "status":
			dead := map[string]bool{}
			for _, d := range c.Dead() {
				dead[d] = true
			}
			for i, a := range addrs {
				state := "UP  "
				if dead[a] {
					state = "DOWN"
				}
				fmt.Printf("  node %d  %s  %s  %d keys\n", i, state, a, nodes[i].Len())
			}
		case len(f) == 1 && f[0] == "exit":
			return
		case len(f) > 0:
			fmt.Println("?")
		}
		fmt.Print("> ")
	}
}
