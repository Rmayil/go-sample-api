package trace

import (
	"context"
	"encoding/json"
	"github.com/jackc/pgx/v4/pgxpool"
	"go.uber.org/zap"
	"time"
)

type Store struct {
	log *zap.SugaredLogger
	db  *pgxpool.Pool
}

func NewStore(log *zap.SugaredLogger, db *pgxpool.Pool) Store {
	return Store{
		log: log,
		db:  db,
	}
}

func (s Store) Create(ctx context.Context, trace Trace) error {
	attributeJson, err := json.Marshal(trace.Attributes)

	if err != nil {
		return err
	}

	if _, err := s.db.Exec(ctx,
		"INSERT INTO t2 (id,  timestamp, attributes) VALUES ($1, $2, $3)", trace.ID, trace.Timestamp, attributeJson); err != nil {
		return err
	}

	return nil
}

func (s Store) QueryByTimestampAndKeyValue(ctx context.Context, startTimestamp time.Time, endTimestamp time.Time, key string, value string) (Ids, error) {

	attributes := &Attributes{
		Attribute{
			Key:   key,
			Value: value,
		},
	}

	attributeJson, err := json.Marshal(attributes)

	if err != nil {
		return Ids{}, err
	}

	query := `SELECT id FROM t2 where attributes @> $1 AND timestamp between $2 and $3`

	rows, err := s.db.Query(ctx, query, attributeJson, startTimestamp, endTimestamp)

	if err != nil {
		return Ids{}, err
	}

	defer rows.Close()

	var traceIds []string

	for rows.Next() {
		var traceId string
		if err := rows.Scan(&traceId); err != nil {
			return Ids{}, err
		}
		traceIds = append(traceIds, traceId)
	}
	return Ids{
		Ids: traceIds,
	}, nil
}
