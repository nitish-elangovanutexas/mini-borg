// Package scheduler decides which worker runs which waiting task.
//
// Plan is a pure function of the replicated state. Its result is a proposal: the
// state machine checks every placement again when it commits, because the plan of
// a deposed leader can commit after a newer one.
package scheduler

import (
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
)

// candidate is a worker with the resources that this plan has left on it.
type candidate struct {
	worker *cluster.Worker
	free   cluster.Resources
}

// Plan places up to limit waiting tasks, oldest job first. A task that fits
// nowhere is skipped, so that it does not block smaller ones behind it.
func Plan(s *cluster.State, limit int) []cluster.Placement {
	var candidates []*candidate
	for _, w := range s.Workers() {
		if w.Alive {
			candidates = append(candidates, &candidate{worker: w, free: w.Free()})
		}
	}
	if len(candidates) == 0 {
		return nil
	}

	var plan []cluster.Placement
	// Free resources only shrink within a plan, so a request that found no room
	// need not be tried again. This keeps a long queue of equal tasks cheap.
	type request struct {
		need     cluster.Resources
		watchdog bool
	}
	hopeless := map[request]bool{}
	spread := map[cluster.JobID]map[string]int{} // tasks per worker, for Spread jobs
	for _, id := range s.Pending() {
		if len(plan) == limit {
			break
		}
		job := s.Job(id.Job)
		need := job.Spec.Resources
		kind := request{need, job.Spec.KilledOnDisconnect()}
		if hopeless[kind] {
			continue
		}
		var siblings map[string]int
		if job.Spec.Strategy == cluster.Spread {
			if spread[id.Job] == nil {
				spread[id.Job] = tasksPerWorker(job)
			}
			siblings = spread[id.Job]
		}
		best := choose(candidates, job.Spec, siblings)
		if best == nil {
			hopeless[kind] = true
			continue
		}
		best.free = best.free.Sub(need)
		if siblings != nil {
			siblings[best.worker.Name]++
		}
		plan = append(plan, cluster.Placement{
			Task: id, Worker: best.worker.Name, Incarnation: best.worker.Incarnation,
		})
	}
	return plan
}

// choose filters the workers that accept the task and returns the one that scores
// best, or nil. Ties go to the first name.
//
// Best fit takes the worker with the least left over. Spread, chosen by passing
// siblings, takes the one with the fewest tasks of the same job and among those
// the emptiest.
func choose(candidates []*candidate, spec cluster.JobSpec, siblings map[string]int) *candidate {
	var best *candidate
	var bestLeft float64
	for _, c := range candidates {
		if !c.worker.Accepts(spec, c.free) {
			continue
		}
		left := fractionLeft(c, spec.Resources)
		better := best == nil
		switch {
		case better:
		case siblings == nil:
			better = left < bestLeft
		case siblings[c.worker.Name] != siblings[best.worker.Name]:
			better = siblings[c.worker.Name] < siblings[best.worker.Name]
		default:
			better = left > bestLeft
		}
		if better {
			best, bestLeft = c, left
		}
	}
	return best
}

// fractionLeft is the share of the worker that stays free after placing need,
// between 0 and 2. Shares make CPU and memory comparable.
func fractionLeft(c *candidate, need cluster.Resources) float64 {
	left := c.free.Sub(need)
	return float64(left.CPUMilli)/float64(c.worker.Capacity.CPUMilli) +
		float64(left.MemoryBytes)/float64(c.worker.Capacity.MemoryBytes)
}

func tasksPerWorker(job *cluster.Job) map[string]int {
	n := map[string]int{}
	for _, t := range job.Tasks {
		if t.State.Placed() {
			n[t.Worker]++
		}
	}
	return n
}
