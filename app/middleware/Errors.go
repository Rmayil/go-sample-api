package middleware

import (
	"context"
	"go.uber.org/zap"
	"net/http"
	"trace-service/app/config"
	"trace-service/app/errors"
	"trace-service/app/util"
)

func Errors(log *zap.SugaredLogger) config.Middleware {

	m := func(handler config.Handler) config.Handler {

		h := func(ctx context.Context, w http.ResponseWriter, r *http.Request) error {

			v, err := util.GetValues(ctx)
			if err != nil {
				log.Info("Shutdown passed from errors")
				return util.NewShutdownError("web value missing from context")
			}

			if err := handler(ctx, w, r); err != nil {

				log.Errorw("ERROR", "trace_id", v.TraceID, "message", err)

				var er errors.ErrorResponse
				var status int
				switch {
				case util.IsFieldErrors(err):
					fieldErrors := util.GetFieldErrors(err)
					er = errors.ErrorResponse{
						Error:  "data validation error",
						Fields: fieldErrors.Fields(),
					}
					status = http.StatusBadRequest

				case errors.IsRequestError(err):
					reqErr := errors.GetRequestError(err)
					er = errors.ErrorResponse{
						Error: reqErr.Error(),
					}
					status = reqErr.Status

				default:
					er = errors.ErrorResponse{
						Error: http.StatusText(http.StatusInternalServerError),
					}
					status = http.StatusInternalServerError
				}

				if err := util.Respond(ctx, w, er, status); err != nil {
					return err
				}

				if util.IsShutdown(err) {
					return err
				}
			}

			return nil
		}

		return h
	}

	return m
}
