package rosedb

import (
	"time"

	"github.com/bwmarrin/snowflake"
	"github.com/prince776/go-dst-kit/dst"
)

// batchIDGen is bwmarrin/snowflake's Node, which rosedb used for batch
// IDs (the same layout, and the same state kept per Batch), on the World's
// clock. On the wall clock, a simulated run's IDs would differ between
// runs of a seed, and Node.Generate's spin, while 4,096 IDs share a
// millisecond, would wait on a clock that only moves when it waits.
type batchIDGen struct {
	mu    dst.Mutex
	node  int64
	epoch time.Time
	set   bool
	time  int64
	step  int64
}

func newBatchIDGen(node int64) *batchIDGen { return &batchIDGen{node: node} }

// Generate returns a new ID, as snowflake.Node.Generate does.
func (g *batchIDGen) Generate(w *dst.World) snowflake.ID {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.set {
		// As snowflake.NewNode: the epoch with this clock's monotonic reading.
		now := w.Now()
		g.epoch = now.Add(time.Unix(snowflake.Epoch/1000, (snowflake.Epoch%1000)*1000000).Sub(now))
		g.set = true
	}
	stepMask := int64(-1 ^ (-1 << snowflake.StepBits))
	now := w.Since(g.epoch).Milliseconds()
	if now == g.time {
		g.step = (g.step + 1) & stepMask
		if g.step == 0 {
			for now <= g.time {
				w.Sleep(time.Microsecond) // snowflake spins; a World's clock moves when we wait
				now = w.Since(g.epoch).Milliseconds()
			}
		}
	} else {
		g.step = 0
	}
	g.time = now
	return snowflake.ID(now<<(snowflake.NodeBits+snowflake.StepBits) | g.node<<snowflake.StepBits | g.step)
}
