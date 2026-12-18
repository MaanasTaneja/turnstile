package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	uuid "github.com/google/uuid"

	turnstilev1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
)

const _maxTolerableErrors = 4
const window = 4 * time.Second // 4 seconds.
const _maxRetries = 3

type Worker struct {
	workerId string // each worker process gets a uuid, so when it provisions it doesnt
	// clobber the other workers work - if it runs on a single k8s pod that is.
	activeThreads int
	errorChannel  chan error
	logger        *slog.Logger

	toolChain ToolChain
	store     Store
}

func NewWorker(store Store, logger *slog.Logger, toolChain ToolChain) *Worker {
	return &Worker{
		workerId:      uuid.NewString(),
		activeThreads: 0,
		store:         store,
		logger:        logger,
		errorChannel:  make(chan error),
		toolChain:     toolChain,
	}
}

func copyFile(srcPath string, dstPath string) error {
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer src.Close()

	dst, err := os.Create(dstPath)
	if err != nil {
		return err
	}
	defer dst.Close()

	buf := make([]byte, 32*1024) // 32kb buffer

	for {
		n, readErr := src.Read(buf)

		if n > 0 {
			// if we did read somethign  from the file.
			m, writeErr := dst.Write(buf[:n])
			if writeErr != nil {
				return writeErr
			}

			if m != n {
				return io.ErrShortWrite
			}
		}

		if readErr == io.EOF {
			break
		}

		if readErr != nil {
			return fmt.Errorf("copy buffer fail: %w", readErr)
		}
	}

	return nil // file should be copied by this point.
}

func (r *Worker) run(ctx context.Context, ctxCancel context.CancelFunc, concurrency int) {
	// this should go the error waiting group and launch these workers
	// i would also say since this is a very large proces, if we can cache this shit the better
	// cache what though?

	// now here we can start this is the rworker that fires off all threads , do i need context check here.
	// supervisor will also cancel btw the parent context?

	go r.supervisor(ctx, ctxCancel) // launch supervisor thread.

	var wg sync.WaitGroup

	for i := 0; i < concurrency; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			r.activeThreads++
			r.work(ctx, fmt.Sprintf("%s_%d", r.workerId, r.activeThreads), false)
		}()
	}

	wg.Wait()

}

func (r *Worker) work(ctx context.Context, threadId string, persist bool) error {
	// worker loop is very important
	// so we will use this parent context to stop claiing new jobs
	// but we will create jobs always with background context?
	// lets do it based on persist, since sometimes id rather just kill everyhwr
	// maybe if there is sig kill you kill kill, ctrl c you let?

	for {
		// check context
		select {
		case <-ctx.Done():
			return nil
		default: // this makes the worker non blocking!
		}

		// if context is not done, then keep working!
		// claim job , claim job must also store a few extrea things

		// should only claim a particlar row if we are within th max attempts (internal column)
		// and lock that column, not that its needed to have that as a columnm
		// but i guess we can just pop worker number + timestamp?

		job, err := r.claimJob(ctx, threadId)

		if err != nil {
			// worker errors!
			r.errorChannel <- fmt.Errorf("a worker was unable to claim job")
			continue // skip
		}

		if job == nil {
			continue // just skip if Job was not able to be claimed.
		}

		// Process job now.
		jobCtx := ctx
		if persist {
			jobCtx = context.Background()
		}

		if err := r.runJob(jobCtx, job); err != nil {
			// worker errors!
			r.errorChannel <- err
			r.markFailed(context.Background(), job, err)
			continue
		}
	}
}

func (r *Worker) supervisor(parentCtx context.Context, parentCancel context.CancelFunc) error {
	var errorWindow []time.Time

	for {
		select {
		case <-parentCtx.Done():
			return nil
		case <-r.errorChannel:
			//pop all that are in the time window?
			timeNow := time.Now()
			errorWindow = append(errorWindow, timeNow)
			// add the latest error time at the end.

			cutOff := timeNow.Add(-window)

			// Now check the errorWindow slice and see if there
			// is any time inside the queue which is beyind the errorWindow

			counter := 0

			for i := len(errorWindow) - 1; i >= 0; i-- {
				// pop the sliceby four elements, if we are beyond cutoff?
				if errorWindow[i].After(cutOff) {
					// means the this error latest is after cutoff (aka within time window)
					counter++
					continue
				}
				if counter == _maxTolerableErrors {
					// cancel context, since supervisor detected we have done tons of errors in a window.
					parentCancel()
					return fmt.Errorf("breached max error limit, cancelling cluster jobs")
				}
			}

			// we shoudl clear the errorwindow if counter was 0 (basicaly all outdated errors)
			if counter == 0 {
				clear(errorWindow)
			}
		}

	}
}

func (r *Worker) claimJob(ctx context.Context, claimant string) (*turnstilev1.Job, error) {
	select {
	case <-ctx.Done():
		r.logger.Info("context revoked for claim job")
		return nil, nil
	default: // non blocing if context is not done.
	}

	job, err := r.store.ClaimJob(ctx, claimant, _maxRetries)
	if err != nil {
		r.logger.Info("failed to claim job from database", "error", err)
		return nil, nil
	}

	return job, nil
}

func (r *Worker) markFailed(ctx context.Context, job *turnstilev1.Job, errorMessage error) error {
	select {
	case <-ctx.Done():
		r.logger.Info("context revoked for mark fail")
		return nil
	default: // non blocking if context is not done.
	}

	return r.store.MarkJobFailed(ctx, job, errorMessage)
}

func (r *Worker) runJob(ctx context.Context, job *turnstilev1.Job) error {
	// TODO: run one job end to end:
	//   1. provision (or reuse) a venv for job.GetSpec().GetRequirements()
	//   2. materialize job.GetSpec().GetScript() into the toolchain directory
	//   3. exec.CommandContext(interpreter, scriptPath, job.GetSpec().GetArgs()...) with the job timeout
	//   4. capture stdout/stderr + exit code and record success via the store

	info, err := os.Stat(r.toolChain.GetToolChainDirectory())
	if err != nil {
		if os.IsNotExist(err) {
			r.logger.Error("toolchain was not provisioned?")
			return fmt.Errorf("toolchain was not provisioned?")
		}
		return fmt.Errorf("stat toolchain directory: %w", err)
	} else if !info.IsDir() {
		return fmt.Errorf("%s exists but is not a directory", r.toolChain.GetToolChainDirectory())
	}

	return fmt.Errorf("runJob not implemented")
}
