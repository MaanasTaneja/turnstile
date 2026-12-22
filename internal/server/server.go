package server

import (
	"context"
	"log/slog"

	replayv1 "github.com/MaanasTaneja/replay/v1/gen"
)

type DataStore interface {
	// interface for all funcitons in a store and postgres store can implement all this, this is for scalaibilty sake igues
	// but since all in same packaeg we are good.
	// can access anything. we do not initilaze here with postgres just interface here
	// in the api/main grpc server i will create a postgres store and gave it go here
	// it will auto implement (even subset of functions) that are mentioned here!
	// so again postgres object itself created in grpc api server.

	// All operations here are going to be exposed to the grpc server, capiche?
	// through server.store.UpsertVideo() bascially.

	// this is the interface bascially
	// if you want to add more stores in the backend
	// just make a new folder mongostore and have that, that mongo store should have its own
	// caching layer or whateever inside

	// Video Operations
	UpsertVideo(ctx context.Context, video *replayv1.Video) (int, error)
	DeleteVideo(ctx context.Context, id int64) (int, error)
	GetVideoByID(ctx context.Context, id int64) (*replayv1.Video, error)
	UpdateVideo(ctx context.Context, video *replayv1.Video) (int, error)
	AggregateUploadedVideos(ctx context.Context) ([]*replayv1.Video, error)

	// Job Operations

	// Shot Operations

}

type BlobStorage interface {
}

// implement the interafaces here and then add them to the server struct here, and we can initalize the backends we have
// postgres store etc.

// Server implements the generated ReplayServiceServer interface.
//
// This first version uses an in-memory counter so the gRPC connection can be
// exercised before PostgreSQL is introduced. The mutex matters because gRPC
// may call handlers concurrently.
type Server struct {
	replayv1.UnimplementedReplayServiceServer
	dataStore DataStore
	blobStore BlobStorage
	logger    *slog.Logger
}

func New(logger *slog.Logger, store DataStore) *Server {
	return &Server{
		dataStore: store,
		blobStore: nil,
		logger:    logger,
	}
}

func (s *Server) Debug_VideoQuery(ctx context.Context, req *replayv1.DebugVideoQueryRequest) (*replayv1.DebugVideoQueryResponse, error) {
	video, err := s.dataStore.GetVideoByID(ctx, req.VideoId)

	if err != nil {
		return nil, err
	}

	if video == nil {
		return &replayv1.DebugVideoQueryResponse{
			Video: nil,
		}, err
	}

	return &replayv1.DebugVideoQueryResponse{
		Video: video,
	}, nil
}

func (s *Server) Debug_VideoInsert(ctx context.Context, req *replayv1.DebugVideoInsertRequest) (*replayv1.DebugVideoInsertResponse, error) {
	id, err := s.dataStore.UpsertVideo(ctx, req.Video)

	if err != nil {
		return nil, err
	}

	if id == -1 {
		return &replayv1.DebugVideoInsertResponse{
			Id: -1,
		}, err
	}

	return &replayv1.DebugVideoInsertResponse{
		Id: int64(id),
	}, nil
}

func (s *Server) Debug_VideoDelete(ctx context.Context, req *replayv1.DebugVideoDeleteRequest) (*replayv1.DebugVideoDeleteResponse, error) {
	id, err := s.dataStore.DeleteVideo(ctx, req.VideoId)

	if err != nil {
		return nil, err
	}

	if id == -1 {
		return &replayv1.DebugVideoDeleteResponse{
			Sucess: false,
		}, err
	}

	return &replayv1.DebugVideoDeleteResponse{
		Sucess: true,
	}, nil
}
