package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"time"

	uuid "github.com/google/uuid"

	replayv1 "github.com/MaanasTaneja/turnstile/proto/turnstile/v1"
)

// okay there is one problem, i feel like our job proto and the one in the table is different
// there is some issue, some reconcilation is requrid.

const _maxTolerableErrors = 4
const window = 4 * time.Second // 4 seconds.
const _maxRetries = 3

type ReplayWorker struct {
	workerId string // each worker process gets a uuid, so when it provisions it doesnt
	// clobber the other workers work - if it runs on a single k8s pod that is.
	activeThreads int
	errorChannel  chan error
	logger        *slog.Logger
	parserPath    string

	toolChain ToolChain
	store     Store
}

func NewReplayWorker(store Store, logger *slog.Logger, toolChain ToolChain, parserPath string) *ReplayWorker {
	return &ReplayWorker{
		workerId:      uuid.NewString(),
		activeThreads: 0,
		store:         store,
		logger:        logger,
		errorChannel:  make(chan error),
		parserPath:    parserPath, // this is what the worker will run (the script itself)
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
			return fmt.Errorf("copy buffer fail", "error", readErr)
		}
	}

	return nil // file should be copied by this point.
}

func getJobVideo(job *replayv1.Job) {
	// this hsoul dget video, get the storage uri. (here is where the microsevcie grpc model helps us out,
	// we can just make rpc calls to get video! and not have to manually roll a query http request ykwim!)
	return
}

func (r *ReplayWorker) run(ctx context.Context, ctxCancel context.CancelFunc, concurrency int) {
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

func (r *ReplayWorker) work(ctx context.Context, threadId string, persist bool) error {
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

		// parser berson aka the parser file path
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
		videoParseCtx := ctx
		if persist {
			videoParseCtx = context.Background()
		}

		// parse video will also require many changes, i need to piece by piece recieve the json
		// through an std out pipe json piece by json, assembed and sent back.
		// this will all get stored into the video shots table. whic will be another can of worms.

		if err := r.parseVideo(videoParseCtx, job); err != nil {
			// worker errors!
			r.errorChannel <- err
			r.markFailed(context.Background(), job, err)
			continue
		}
	}
}

func (r *ReplayWorker) supervisor(parentCtx context.Context, parentCancel context.CancelFunc) error {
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

func (r *ReplayWorker) claimJob(ctx context.Context, claimant string) (*replayv1.Job, error) {
	select {
	case <-ctx.Done():
		r.logger.Info("context revoked for claim job")
		return nil, nil
	default: // non blocing if context is not done.
	}

	job, err := r.store.ClaimJob(ctx, r.parserPath, claimant, _maxRetries)
	if err != nil {
		r.logger.Info("failed to claim job from database", "error", err)
		return nil, nil
	}

	return job, nil
}

func (r *ReplayWorker) markFailed(ctx context.Context, job *replayv1.Job, errorMessage error) error {
	select {
	case <-ctx.Done():
		r.logger.Info("context revoked for mark fail")
		return nil
	default: // non blocking if context is not done.
	}

	return r.store.MarkJobFailed(ctx, job, errorMessage)
}

func (r *ReplayWorker) parseVideo(ctx context.Context, job *replayv1.Job) error {
	// this hsould fire the command (python script and await its output.)
	// this should get job id? here perahps we can cache this shit?

	// so lets do this, we will do json decoder that will take a output pipe from the python parser
	// and then it will read read, and store in a essentially a slice of msga of json
	// aka the actual structure of what will be sent into the data baase
	// i could either just send it here? directly? or collect and then fan out
	// to ensure its not sequential?

	// perhaps i could also do this? provisioning script needs to be installed as well
	// since i need to run a stupid python script right

	// so the worker must provision an environment for this? and then it has to run that and then thats it?
	// how to handle mutliple workers?

	// provisoning code is now done, now we can just use the toolchain which should have everything populated.
	// like the interperter path should be there. and we can copy the scipt here into the toolchain dir
	// and then run comand context with the interpeter path easy!

	// first check if the scrip tis in the folder or not

	info, err := os.Stat(r.toolChain.GetToolChainDirectory())
	if err != nil {
		if os.IsNotExist(err) {
			r.logger.Error("toolchain was not provisioned?")
			// we need to send error into errchannel here.
			return fmt.Errorf("toolchain was not provisioned?")
		} else {
			return fmt.Errorf("toolchain was not provisioned?")
		}
	} else if !info.IsDir() {
		return fmt.Errorf("%s exists but is not a directory", r.toolChain.GetToolChainDirectory())
	}

	// okay now we should be ready to start. copy into  thisfoldder

	err = copyFile(r.parserPath, fmt.Sprintf(r.toolChain.GetToolChainDirectory(), "/parser.py"))
	if err != nil {
		return fmt.Errorf("could not copy parser into toolchain directory")
	}

	// okay now we can run this shit, finally, on the video?
	// oh i just remembered i need to get the video also inside the toolchain direcotory..
	// so good that i have the copyfile function.

	// how the fuck am i getting the vidoe here oh my god.. i thikn i need to open up the
	// table again? is it in the job ? or ? oh yeah from job get video id, andthen
	// query the stupid video path and that should do it, then copy file?
	// i should have a download thing that wil dowload the file but if vide path is local
	// then just copy file uit?

	// i culd load load the file in memory? or download to this worker pod?
	// but first will need disambiguate whether its a local file or a file sotred in s3? since the
	// mechanism would depend on that.

	// i thikn this is the idea, wheever we upsert anything via replay ctl
	// ill just make sure its always in this format https://localhost://PATH here?
	// and then depdening on env, replay ctl can insert any scanned videos like that
	// and i can disambiguate this here!

	// okay astra actually gave a good idea, this disamibigation could be file://, s3:// , and https://
	// so ffor file case, copy direct, for s3 case, steeam the file down, and for https you will copy file directly.
	// and this storage uri will be consitrcted in the api and not replayctl
	// the api will will jjst recieve bytes from replay ctl, which will then replay these to the required destination, based
	// on api server where its runnig (local mode, s3 provided or some other clud backend provided)
	// and it will create  a video record accrdinfly with that storage uri.

	cmd := exec.CommandContext(ctx, "python3", "")

	return nil
}
