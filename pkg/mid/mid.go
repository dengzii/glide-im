// Package mid generates process-unique, roughly time-ordered int64 message IDs.
//
// Layout (snowflake-style): 41 bits of milliseconds since a fixed epoch,
// 10 bits of node ID, 12 bits of per-millisecond sequence. IDs are positive,
// fit in int64, and sort by generation time within a node. Call SetNode once at
// startup with a node-distinct value (e.g. a hash of the gateway ID) before
// generating IDs; the default node is 0, which is safe for single-node
// deployments.
package mid

import (
	"sync"
	"time"
)

const (
	// epochMS is 2020-01-01T00:00:00Z in Unix milliseconds. 41 bits of
	// milliseconds cover ~69 years from this epoch.
	epochMS  int64 = 1577836800000
	nodeBits       = 10
	seqBits        = 12
	maxSeq         = (1 << seqBits) - 1
	maxNode        = (1 << nodeBits) - 1
)

var (
	mu     sync.Mutex
	node   int64
	lastMS int64
	seq    int64
)

// SetNode sets the node identifier used in generated IDs. Only the low 10 bits
// are kept. Call before the first Next; changing it later can produce IDs that
// collide with earlier ones from this process.
func SetNode(id int64) {
	mu.Lock()
	node = id & maxNode
	mu.Unlock()
}

// Next returns a unique positive int64 ID. It is safe for concurrent use.
// Throughput is capped at 4096 IDs per millisecond per node; beyond that Next
// waits for the next millisecond.
func Next() int64 {
	mu.Lock()
	now := time.Now().UnixMilli()
	if now < lastMS {
		// Clock moved backwards: stay on the last seen millisecond so IDs
		// remain unique and monotonic within this process.
		now = lastMS
	}
	if now == lastMS {
		seq++
		if seq > maxSeq {
			for now <= lastMS {
				mu.Unlock()
				time.Sleep(100 * time.Microsecond)
				mu.Lock()
				now = time.Now().UnixMilli()
			}
			seq = 0
		}
	} else {
		seq = 0
	}
	lastMS = now
	s, n := seq, node
	mu.Unlock()
	return (now-epochMS)<<(nodeBits+seqBits) | n<<seqBits | s
}
