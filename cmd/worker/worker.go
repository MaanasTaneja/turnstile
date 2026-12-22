package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"time"

	uuid "github.com/google/uuid"

	replayv1 "github.com/MaanasTaneja/replay/v1/gen"
)

// okay there is one problem, i feel like our job proto and the one in the table is different
// there is some issue, some reconcilation is requrid.

const _maxTolerableErrors = 4
const window = 4 * time.Second // 4 seconds.
const _maxRetries = 3

var _filepathRegex = regexp.MustCompile(`(?:~|\.{1,2})?(?:/[^/\x00\s]+)+/?`)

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

func streamVideo() error {
	return nil
}

func (r *ReplayWorker) materalizeJobVideo(ctx context.Context, job *replayv1.Job) (string, error) {
	// this hsoul dget video, get the storage uri. (here is where the microsevcie grpc model helps us out,
	// we can just make rpc calls to get video! and not have to manually roll a query http request ykwim!)
	video, err := r.store.GetVideoByID(ctx, job.GetVideoId())
	if err != nil {
		r.logger.Error("could not fetch video for job", "error", err)
		return "", err
	}

	type uriScheme struct {
		full     string
		backend  string
		path     string
		filename string
	}

	uri := func(uri string) uriScheme {
		parts := strings.Split(video.GetStorageUri(), "://")
		return uriScheme{
			full:     uri,
			backend:  parts[0],
			path:     parts[1],
			filename: parts[len(parts)-1],
		}
	}(video.GetStorageUri())

	// now once we haev uri we can switch case on this bithc

	switch uri.backend {

	case "file":
		// in this case we simply jsut copy local file to wokrer space. (this is case of lcoal execution of apiserver)
		// copy this to toolchain directory basically thats it, there only we willl have the python interpertor and shit.
		if err := copyFile(uri.path, fmt.Sprintf("%s/%s", r.toolChain.GetToolChainDirectory(), uri.filename)); err != nil {
			// this shit is fatal
			r.logger.Error("could not copy/materalize the video file, this shit is fatal", "error", err)
			return fmt.Sprintf("%s/%s", r.toolChain.GetToolChainDirectory(), uri.filename), err
		}
		return "", nil // job video has been materalized.
	case "s3":
		// // here we have to stream shit from s3 basically. this is once the worker is deployed.
		// // here we might have to sue the full uri
		// storageURL, err := url.Parse(uri.full)
		// if err != nil {
		// 	r.logger.Error("could not parse storage uri, this shit is fatal", "error", err)
		// 	return err
		// }

		// bucket := storageURL.Host
		// key := strings.TrimPrefix(storageURL.Path, "/")

		// result, err := s3Client.GetObject()
		// ill implment this s3 shit later. or like i said very eloquently below.. fuck off.

	case "https":
		// fuck off.

	}

	return "", nil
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

	// okay so there has to be an s3 setup, since we need to extract shit direct from s3. or rn keep local.

	videoPath, err := r.materalizeJobVideo(ctx, job)
	if err != nil {
		// fatal
		return fmt.Errorf("could not materalize video into worker toolchain.")
	}

	// now we can execute the command finally, since toolchain is done and so is the video here
	// pipe result out here ? it shoudl return a json file path? (that it will create inside?)
	// or i could pipe the whole result here but it may be too long and can stack overflow?
	// might be better to write to a file?

	cmd := exec.CommandContext(ctx, r.toolChain.GetToolChainInterpreterPath(), fmt.Sprintf("--video %s", videoPath))

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("could not open out pipe for script run")
	}

	stderr, err := cmd.StderrPipe()
	if err != nil {
		return fmt.Errorf("could not open err pipe for script run")
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("could not launch the parsing script")
	}

	// i should probably drain both the pipes concurrently and then cmd.wait()

	var out []string
	var errs []string

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		outScanner := bufio.NewScanner(stdout)

		for outScanner.Scan() {
			out = append(out, outScanner.Text())
		}

	}()

	go func() {
		defer wg.Done()
		errScanner := bufio.NewScanner(stderr)

		for errScanner.Scan() {
			errs = append(errs, errScanner.Text())
		}

	}()

	waitErr := cmd.Wait()

	wg.Wait()

	if waitErr != nil {
		return fmt.Errorf("script ended early for some reason,")
	}

	// now out should have all the outputs? or should recieve the json file fro the python parser

	outputJsonFile := _filepathRegex.FindString(strings.Join(out, ""))
	if outputJsonFile == "" {
		// parser didnt generate a file? not possible
		return fmt.Errorf("parser didnt make a file the fuck?")
	}
	// block until everything is drained.
	// upsertShots() here after json loaded we must upsert shots to the db finally (back)

	// read this file and then unmarshal to a structure that describes a bunch of shots

	// then we can upsert these bitches into postgres and we are finally done with the workrer process.

	// and then i gotta finish this, since thisis bascially the last part of the entire main project
	// once this is all working that means the whole system works, then setup replay ctl to work with this and call these commands
	// and thats it!
	// then search will be made in the apiserver only, which would be a much cooler thing to work on but infra is done!
	// oh replay would be so cool man.. it would be so fucking cool
	// ill also make it, somehow, perhaps i could make it pipe json itself through python
	// i shoudl do tht. actally since i coudl upsert shots as soon as they come? or cahce them here?
	// atleasy i woulnt have to like do stpid file loading which is slow.

	// okay remember so what i was doing is the std out wil have the file path
	// that we will read. and then we will read the json file, and generate a bunch of shots. and thren upsert the shots thats it.
	// once this is done, then only will i be able to get to the fun stuff that is the searhc. holy shit this took long as fuck.

	fileBytes, err := os.ReadFile(outputJsonFile)
	if err != nil {
		return fmt.Errorf("could not read the parsed generated shots file.")
	}

	var rawShots []json.RawMessage
	if err := json.Unmarshal(fileBytes, &rawShots); err != nil {
		return fmt.Errorf("unmarshal shots %w", err)
	}

	shots := make([]*replayv1.Shot, 0, len(rawShots))

	for i := range rawShots {
		shot := &replayv1.Shot{}

		if err := json.Unmarshal(rawShots[i], shot); err != nil {
			return fmt.Errorf("unmarshal shots %d: %w", i, err)
		}

		shots = append(shots, shot)
	}

	// might need an interop layer between proto messages and our data models? perhaps no i dont need it right now
	// this should do the trick i dont need ot think too much here, fuck everythign esle. whateer i dont care.

	// now upsert and end mark job as complete

	if err := r.store.CommitParseResult(ctx, job, shots); err != nil {
		return fmt.Errorf("failed in committing shots to db and/or marking as job sucessful")
	}

	return nil
}
