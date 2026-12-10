package replay

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// replayTotal считает replay по результату.
// Допустимые значения result: success, skipped, error, dry_run.
var replayTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "replay_total",
	Help: "Total replay operations by result.",
}, []string{"result"})
