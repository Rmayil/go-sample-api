package middleware

import (
	"context"
	"go.uber.org/zap"
	"net/http"
	"time"
	"trace-service/app/config"
	"trace-service/app/util"
)

func Logger(log *zap.SugaredLogger) config.Middleware {

	m := func(handler config.Handler) config.Handler {

		h := func(ctx context.Context, w http.ResponseWriter, r *http.Request) error {

			v, err := util.GetValues(ctx)

			if err != nil {
				log.Info("shutdown passed from logger.go")
				return err
				//return util.NewShutdownError("web value missing from context")
			}

			log.Infow("request started", "trace_id", v.TraceID, "method", r.Method, "path", r.URL.Path,
				"remoteaddr", r.RemoteAddr)

			err = handler(ctx, w, r)

			log.Infow("request completed", "trace_id", v.TraceID, "method", r.Method, "path", r.URL.Path,
				"remoteaddr", r.RemoteAddr, "statuscode", v.StatusCode, "since", time.Since(v.Now))

			return err
		}

		return h
	}

	return m
}
