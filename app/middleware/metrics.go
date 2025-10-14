package middleware

import (
	"context"
	"net/http"
	"trace-service/app/config"
	"trace-service/app/metrics"
)

func Metrics() config.Middleware {

	m := func(handler config.Handler) config.Handler {

		h := func(ctx context.Context, w http.ResponseWriter, r *http.Request) error {

			ctx = metrics.Set(ctx)

			err := handler(ctx, w, r)
			metrics.AddRequests(ctx)
			metrics.AddGoroutines(ctx)

			if err != nil {
				metrics.AddErrors(ctx)
			}
			return err
		}

		return h
	}

	return m
}
