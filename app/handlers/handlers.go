package handlers

import (
	"expvar"
	"github.com/jackc/pgx/v4/pgxpool"
	"go.uber.org/zap"
	"net/http"
	"net/http/pprof"
	"os"
	"trace-service/app/config"
	"trace-service/app/domain/trace"
	"trace-service/app/handlers/debug"
	"trace-service/app/handlers/v1/tracegrp"
	"trace-service/app/middleware"
)

type Options struct {
	corsOrigin string
}

func WithCORS(origin string) func(opts *Options) {
	return func(opts *Options) {
		opts.corsOrigin = origin
	}
}

type APIMuxConfig struct {
	Shutdown chan os.Signal
	Log      *zap.SugaredLogger
	DB       *pgxpool.Pool
}

// APIMux constructs a http.Handler with all application routes defined.
func APIMux(cfg APIMuxConfig) *config.App {

	app := config.NewApp(
		cfg.Shutdown,
		middleware.Logger(cfg.Log),
		middleware.Errors(cfg.Log),
	)

	v1(app, cfg)

	return app
}

func v1(app *config.App, cfg APIMuxConfig) {

	const version = "v1"

	tgh := tracegrp.Handlers{
		Trace: trace.NewCore(cfg.Log, cfg.DB),
	}
	app.Handle(http.MethodGet, version, "/trace", tgh.Test)
	app.Handle(http.MethodGet, version, "/trace/:start-timestamp/:end-timestamp/:key/:value", tgh.Query)
	app.Handle(http.MethodPost, version, "/trace", tgh.Create)
}

func DebugStandardLibraryMux() *http.ServeMux {
	mux := http.NewServeMux()

	// Register all the standard library debug endpoints.
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	mux.Handle("/debug/vars", expvar.Handler())

	return mux
}

func DebugMux(build string, log *zap.SugaredLogger, db *pgxpool.Pool) http.Handler {
	mux := DebugStandardLibraryMux()

	// Register debug check endpoints.
	cgh := debug.Handlers{
		Build: build,
		Log:   log,
		DB:    db,
	}
	mux.HandleFunc("/debug/readiness", cgh.Readiness)
	mux.HandleFunc("/debug/liveness", cgh.Liveness)
	return mux
}
