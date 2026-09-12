package store

import (
	"context"
	"fmt"
	"strings"
	"time"

	replayv1 "github.com/MaanasTaneja/replay/v1/gen"
)

func videoStatusToDatabase(status replayv1.VideoStatus) (string, error) {
	switch status {
	case replayv1.VideoStatus_VIDEO_STATUS_UPLOADING:
		return "uploading", nil

	case replayv1.VideoStatus_VIDEO_STATUS_UPLOADED:
		return "uploaded", nil

	case replayv1.VideoStatus_VIDEO_STATUS_UPLOAD_FAILED:
		return "upload_failed", nil

	default:
		return "", fmt.Errorf("unsupported video status: %s", status)
	}
}

func videoStatusFromDatabase(status string) (replayv1.VideoStatus, error) {
	switch status {
	case "uploading":
		return replayv1.VideoStatus_VIDEO_STATUS_UPLOADING, nil

	case "uploaded":
		return replayv1.VideoStatus_VIDEO_STATUS_UPLOADED, nil

	case "upload_failed":
		return replayv1.VideoStatus_VIDEO_STATUS_UPLOAD_FAILED, nil

	default:
		return replayv1.VideoStatus_VIDEO_STATUS_UNSPECIFIED,
			fmt.Errorf("unknown database video status %q", status)
	}
}

func (p *PostgresStore) UpsertVideo(ctx context.Context, video *replayv1.Video) (int, error) {
	if err := p.pool.Ping(ctx); err != nil {
		p.logger.Error("Postgres is not available!", "error", err)
		return -1, err
	}

	if video == nil {
		p.logger.Error("empty data sent!")
		return -1, fmt.Errorf("video object empty")
	}

	// Confirm that Postgres is up and the data is solid.
	columnsList, err := p.listTableColumns(ctx, "videos", []string{"id", "created_at"})
	if err != nil {
		p.logger.Error("could not list video table columns!")
		return -1, fmt.Errorf("video table column list error")
	}

	columnsListString := strings.Join(columnsList, ", ")

	query := fmt.Sprintf(`INSERT INTO %s (%s) 
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING id`,
		"videos",
		columnsListString)

	databaseStatus, err := videoStatusToDatabase(video.GetStatus())
	if err != nil {
		return -1, err
	}

	rows, err := p.pool.Query(
		ctx,
		query,
		video.StorageUri,
		databaseStatus,
		video.OrignalFilename,
		video.ContentType,
		video.StoredBytes,
		video.Sha256,
	)

	if err != nil {
		p.logger.Error("could not insert video row into table!")
		return -1, fmt.Errorf("video record insertion error")
	}

	defer rows.Close()

	var createdId int

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return -1, err
		}
		return -1, fmt.Errorf("insert returned no id")
	}

	if err := rows.Scan(&createdId); err != nil {
		return -1, err
	}

	return createdId, nil // you can use this to update the video data model outside (id)
}

func (p *PostgresStore) GetVideoByID(ctx context.Context, id int64) (*replayv1.Video, error) {
	if err := p.pool.Ping(ctx); err != nil {
		p.logger.Error("Postgres is not available!", "error", err)
		return nil, err
	}

	// Confirm that Postgres is up and the data is solid.
	columnsList, err := p.listTableColumns(ctx, "videos", []string{})
	if err != nil {
		p.logger.Error("could not list video table columns!")
		return nil, fmt.Errorf("video table column list error")
	}

	columnsListString := strings.Join(columnsList, ", ")

	query := fmt.Sprintf(
		`SELECT %s
        FROM %s
        WHERE id = $1`,
		columnsListString,
		"videos",
	)

	rows, err := p.pool.Query(ctx, query, id)

	if err != nil {
		p.logger.Error("could not select video row from table!")
		return nil, fmt.Errorf("video record selection error")
	}

	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			p.logger.Error("could not select video row from table!")
			return nil, fmt.Errorf("video record selection error")
		}
		return nil, nil // no such row found in the db.
	}

	var videoId, storedBytes int
	var storageURI, orignalFilename, contentType, sha256 string
	var createdAt time.Time
	var videoStatus string

	err = rows.Scan(
		&videoId,
		&storageURI,
		&videoStatus,
		&orignalFilename,
		&contentType,
		&storedBytes,
		&sha256,
		&createdAt,
	)

	if err != nil {
		return nil, err
	}

	protoStatus, err := videoStatusFromDatabase(videoStatus)
	if err != nil {
		return nil, err
	}

	// In go, we can retunr an address directly created from mmroy eithin a functio
	// go unlike c does not destory as soon as we go out of scope, it has a GC
	// and if  a varibale escapes a function it will survive it.

	return &replayv1.Video{
		Id:              int64(videoId),
		StorageUri:      storageURI,
		Status:          protoStatus,
		StoredBytes:     int64(storedBytes),
		Sha256:          sha256,
		ContentType:     contentType,
		OrignalFilename: orignalFilename,
	}, nil
}

func (p *PostgresStore) UpdateVideo(ctx context.Context, video *replayv1.Video) (int, error) {
	if err := p.pool.Ping(ctx); err != nil {
		p.logger.Error("Postgres is not available!", "error", err)
		return -1, err
	}

	if video == nil {
		p.logger.Error("empty data sent!")
		return -1, fmt.Errorf("video object empty")
	}

	// Confirm that Postgres is up and the data is solid.
	columnsList, err := p.listTableColumns(ctx, "videos", []string{"id", "created_at"})
	if err != nil {
		p.logger.Error("could not list video table columns!")
		return -1, fmt.Errorf("video table column list error")
	}

	// need to generate the SET = %1 etc
	var idPlaceholder string
	var setString string
	for i, col := range columnsList {
		setString += fmt.Sprintf("SET %s = %d", col, i+1)
		if i+1 > len(columnsList) {
			idPlaceholder = fmt.Sprintf("$%d", i+1)
			break
		}
		setString += ", "
	}

	query := fmt.Sprintf(`UPDATE %s
		%s
		WHERE id = %s
		RETURNING id`,
		"videos",
		setString,
		idPlaceholder)

	databaseStatus, err := videoStatusToDatabase(video.GetStatus())
	if err != nil {
		return -1, err
	}

	rows, err := p.pool.Query(
		ctx,
		query,
		video.StorageUri,
		databaseStatus,
		video.OrignalFilename,
		video.ContentType,
		video.StoredBytes,
		video.Sha256,
		video.Id,
	)

	if err != nil {
		p.logger.Error("could not update video row into table!")
		return -1, fmt.Errorf("video record updation error")
	}

	defer rows.Close()

	var updateId int

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return -1, err
		}
		return -1, fmt.Errorf("insert returned no id")
	}

	if err := rows.Scan(&updateId); err != nil {
		return -1, err
	}

	return updateId, nil
}

func (p *PostgresStore) DeleteVideo(ctx context.Context, id int64) (int, error) {
	if err := p.pool.Ping(ctx); err != nil {
		p.logger.Error("Postgres is not available!", "error", err)
		return -1, err // popped id
	}

	query := fmt.Sprintf(`DELETE FROM %s
	WHERE id = $1
	RETURNING id`,
		"videos")

	rows, err := p.pool.Query(ctx, query, id)
	if err != nil {
		p.logger.Error("could not delete video row from table!")
		return -1, fmt.Errorf("video record deletion error")
	}

	defer rows.Close()

	var deletedId int
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return -1, err
		}
		return -1, fmt.Errorf("delete returned no id")
	}

	if err := rows.Scan(&deletedId); err != nil {
		return -1, err
	}

	return deletedId, nil
}

func (p *PostgresStore) AggregateUploadedVideos(ctx context.Context) ([]*replayv1.Video, error) {
	if err := p.pool.Ping(ctx); err != nil {
		p.logger.Error("Postgres is not available!", "error", err)
		return nil, err // popped id
	}

	return nil, nil
}
