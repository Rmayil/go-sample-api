package middleware

import (
	"context"
	"fmt"
	"net/http"
	"runtime/debug"
	"trace-service/app/config"
	"trace-service/app/metrics"
)

func Panics() config.Middleware {

	m := func(handler config.Handler) config.Handler {

		h := func(ctx context.Context, w http.ResponseWriter, r *http.Request) (err error) {

			defer func() {
				rec := recover()
				trace := debug.Stack()
				err = fmt.Errorf("PANIC [%v] TRACE[%s]", rec, string(trace))
				metrics.AddPanics(ctx)
			}()

			return handler(ctx, w, r)
		}

		return h
	}

	return m
}
