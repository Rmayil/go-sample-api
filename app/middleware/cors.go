package middleware

import (
	"context"
	"net/http"
	"trace-service/app/config"
)

// Cors sets the response headers needed for Cross-Origin Resource Sharing
func Cors(origin string) config.Middleware {

	// This is the actual middleware function to be executed.
	m := func(handler config.Handler) config.Handler {

		// Create the handler that will be attached in the middleware chain.
		h := func(ctx context.Context, w http.ResponseWriter, r *http.Request) error {

			// Set the CORS headers to the response.
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Methods", "POST, GET, OPTIONS, PUT, DELETE")
			w.Header().Set("Access-Control-Allow-Headers", "Accept, Content-Type, Content-Length, Accept-Encoding, X-CSRF-Token, Authorization")

			// Call the next handler.
			return handler(ctx, w, r)
		}

		return h
	}

	return m
}
