package trace

import (
	"context"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v4/pgxpool"
	"go.uber.org/zap"
	"time"
	"trace-service/app/util"
)

var (
	ErrNotFound = errors.New("cmd id's not found")
)

type Core struct {
	store Store
}

func NewCore(log *zap.SugaredLogger, dbPool *pgxpool.Pool) Core {
	return Core{
		store: NewStore(log, dbPool),
	}
}

func (c Core) Create(ctx context.Context, nt NewTrace, now time.Time) (Trace, error) {

	if err := util.Check(nt); err != nil {
		return Trace{}, fmt.Errorf("validating data: %w", err)
	}

	dbTrace := Trace{
		ID:         nt.ID,
		Attributes: nt.Attributes,
		Timestamp:  time.Unix(nt.Timestamp, 0),
	}

	if err := c.store.Create(ctx, dbTrace); err != nil {
		return Trace{}, fmt.Errorf("create error: %w", err)
	}

	return dbTrace, nil
}

func (c Core) QueryByTimeStampAndKeyValue(ctx context.Context, startTimestamp time.Time, endTimestamp time.Time, key string, value string) (Ids, error) {

	traceIds, err := c.store.QueryByTimestampAndKeyValue(ctx, startTimestamp, endTimestamp, key, value)

	if err != nil {
		return Ids{}, fmt.Errorf("query error: %w", err)
	}

	return traceIds, nil
}
