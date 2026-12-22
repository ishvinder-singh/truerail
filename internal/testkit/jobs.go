package testkit

import "sync"

// RunJobs runs the claimed jobs in parallel and returns how many there were.
func RunJobs(jobs []func(), err error) (int, error) {
	var wg sync.WaitGroup
	for _, job := range jobs {
		wg.Go(job)
	}
	wg.Wait()
	return len(jobs), err
}
