package eventual

import (
	"context"
	"slices"
	"strings"
	"sync"

	"MP3-Distributed-Key-Value-Store/internal/kv"
	"MP3-Distributed-Key-Value-Store/internal/query"
	"MP3-Distributed-Key-Value-Store/internal/replication"
	"MP3-Distributed-Key-Value-Store/internal/store"
	"MP3-Distributed-Key-Value-Store/mp2/logging"
)

// readRepair tags the read repair log lines.
const readRepair logging.LogOperation = "READ_REPAIR"

// repair waits for the answers the get did not, then sends the highest version to
// every replica that answered older or none.
func (e *Eventual) repair(key string, returned store.Version, asked []string, first []replication.Reply, late <-chan query.Response[replication.Reply]) {
	answers := slices.Clone(first)
	for response := range late {
		if response.Err == nil {
			answers = append(answers, response.Value)
		}
	}
	received := make([]string, len(answers))
	for i, answer := range answers {
		received[i] = answer.Node + "=" + versionText(answer.Record)
	}
	logging.LogSystem(readRepair, "read repair get key=%s returned=%s reachable=[%s] responses=[%s]",
		key, returned, strings.Join(asked, " "), strings.Join(received, " "))

	latest := replication.Maximum(answers)
	if !latest.Found {
		return
	}
	// The get's context may be done, so the repairs get their own.
	ctx, cancel := context.WithTimeout(context.Background(), e.group.Timeout)
	defer cancel()
	var wg sync.WaitGroup
	for _, answer := range answers {
		if answer.Record.Version.Compare(latest.Version) < 0 {
			wg.Go(func() { e.repairReplica(ctx, key, latest, answer) })
		}
	}
	wg.Wait()
}

// repairReplica sends latest to the replica behind stale. A replica holding
// something newer keeps it.
func (e *Eventual) repairReplica(ctx context.Context, key string, latest store.Record, stale replication.Reply) {
	reply, err := e.group.Request(key, &latest)(ctx, stale.Node)
	if err != nil {
		logging.LogSystem(logging.Error, "read repair key=%s replica=%s failed: %v", key, stale.Node, err)
		return
	}
	if reply.Record.Version.Compare(latest.Version) > 0 {
		logging.LogSystem(readRepair, "read repair key=%s replica=%s skipped: it already holds %s", key, stale.Node, versionText(reply.Record))
		return
	}
	logging.LogSystem(readRepair, "read repair key=%s replica=%s %s -> %s", key, stale.Node, versionText(stale.Record), versionText(latest))
}

// versionText is the record's version, or NOT_FOUND if the replica does not have the key.
func versionText(r store.Record) string {
	if !r.Found {
		return kv.NotFound.String()
	}
	return r.Version.String()
}
