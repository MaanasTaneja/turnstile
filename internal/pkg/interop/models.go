package interop

// Remmeber to chanfe data models in interop package if we chaneg proto got it.

// Enums

type ReplayJobStatus int
type ReplayVideoStatus int

const (
	JOB_STATUS_UNSPECIFIED ReplayJobStatus = iota
	JOB_STATUS_QUEUED
	JOB_STATUS_RUNNING
	JOB_STATUS_DONE
	JOB_STATUS_FAILED
)

const (
	VIDEO_STATUS_UNSPECIFIED ReplayVideoStatus = iota
	VIDEO_STATUS_UPLOADING
	VIDEO_STATUS_UPLOADED
	VIDEO_STATUS_UPLOAD_FAILED
)

type ReplayVideo struct {
	videoId     int64
	storageURI  string
	videoStatus ReplayVideoStatus
}
