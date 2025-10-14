package tracegrp

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"
	"trace-service/app/domain/trace"
	"trace-service/app/errors"
	"trace-service/app/util"
)

type Handlers struct {
	Trace trace.Core
}

func (h Handlers) Test(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	status := struct {
		Status string
	}{
		Status: "OK",
	}
	return util.Respond(ctx, w, status, http.StatusOK)
}

func (h Handlers) Create(ctx context.Context, w http.ResponseWriter, r *http.Request) error {
	v, err := util.GetValues(ctx)
	if err != nil {
		return util.NewShutdownError("web value missing from context")
	}

	var nt trace.NewTrace

	if err := util.Decode(r, &nt); err != nil {
		return fmt.Errorf("unable to decode payload: %w", err)
	}

	trce, err := h.Trace.Create(ctx, nt, v.Now)

	if err != nil {
		return fmt.Errorf("creating new trace, np[%+v]: %w", nt, err)
	}

	return util.Respond(ctx, w, trce, http.StatusCreated)
}

func (h Handlers) Query(ctx context.Context, w http.ResponseWriter, r *http.Request) error {

	key := util.Param(r, "key")

	if len(key) == 0 {
		return errors.NewRequestError(fmt.Errorf("key is empty [%s]", key), http.StatusBadRequest)
	}

	value := util.Param(r, "value")

	if len(value) == 0 {
		return errors.NewRequestError(fmt.Errorf("value is empty [%s]", key), http.StatusBadRequest)
	}

	startTimestamp, err := strconv.ParseInt(util.Param(r, "start-timestamp"), 10, 64)

	time.UnixMilli(startTimestamp)

	if err != nil {
		return errors.NewRequestError(fmt.Errorf("invalid start time stamp, timestamp[%s]", err), http.StatusBadRequest)
	}

	endTimestamp, err := strconv.ParseInt(util.Param(r, "end-timestamp"), 10, 64)

	if err != nil {
		return errors.NewRequestError(fmt.Errorf("invalid end time stamp, timestamp[%s]", err), http.StatusBadRequest)
	}

	traceIds, err := h.Trace.QueryByTimeStampAndKeyValue(ctx, time.UnixMilli(startTimestamp),
		time.UnixMilli(endTimestamp), key, value)

	if err != nil {
		return fmt.Errorf("unable to query for trace: %w", err)
	}

	return util.Respond(ctx, w, traceIds, http.StatusOK)
}
