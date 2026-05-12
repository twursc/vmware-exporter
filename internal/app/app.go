package app

import (
	"context"
	"github.com/gorilla/mux"
	"net/http"
	"os"
	"os/signal"
	"reflect"
	"sync"
	"syscall"
	"time"
	"vmware-exporter/internal/config"
	"vmware-exporter/internal/vault"
	"vmware-exporter/internal/version"
	"vmware-exporter/internal/vmware"
	"vmware-exporter/pkg/logging"
)

type app struct {
	logger      logging.Logger
	config      interface{}
	appRouter   *mux.Router
	appSrv      *http.Server
	vaultClient vault.Client
	cancel      context.CancelFunc
	wg          sync.WaitGroup
}

func useVault(config interface{}) bool {
	appCfg := reflect.ValueOf(config).Elem()
	return appCfg.FieldByName("UseVault").Interface().(bool)
}

func Run() int {
	app := new()
	vmware.RegisterExporter()

	ctx, cancel := context.WithCancel(context.Background())
	app.cancel = cancel

	if useVault(app.config) {
		app.logger.Info("Use Vault as credential storage for VMWare authentication")
		vaultClient, err := vault.NewClient(app.config, &app.logger)
		if err != nil {
			app.logger.Error(err.Error())
		}

		if vaultClient != nil {
			app.vaultClient = vaultClient
			app.wg.Add(1)
			go app.runVaultKeepAlive(ctx)
		}
	}

	app.start()

	shutdownChan := make(chan os.Signal, 1)
	hupChan := make(chan os.Signal, 1)
	signal.Notify(shutdownChan, syscall.SIGABRT, syscall.SIGQUIT, os.Interrupt, syscall.SIGTERM, syscall.SIGINT)
	signal.Notify(hupChan, syscall.SIGHUP)

	for {
		select {
		case <-hupChan:
			app.config = config.GetConfig()
			app.logger.Info("Reload config from env success")
		case <-shutdownChan:
			app.shutdown()
			return 0
		}
	}

}

func (a *app) runVaultKeepAlive(ctx context.Context) {
	defer a.wg.Done()
	const minBackoff = time.Second
	const maxBackoff = time.Minute
	backoff := minBackoff
	for {
		if ctx.Err() != nil {
			return
		}
		a.vaultClient.KeepAlive()
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func new() *app {
	cfg := config.GetConfig()
	logger := logging.GetLogger()
	logger.Info(""+
		"Start application...",
		logger.String("version", version.Version),
		logger.String("build_time", version.BuildTime),
		logger.String("commit", version.Commit),
	)
	logger.Info("Application logger initialized.")
	router := mux.NewRouter()
	logger.Info("Application router initialized.")

	return &app{
		logger:      logger,
		config:      cfg,
		appRouter:   router,
		appSrv:      nil,
		vaultClient: nil,
	}
}

func (a *app) start() {
	a.parseArgs()
	a.startAppHTTPServer()
}

func (a *app) startAppHTTPServer() {
	exporterHandler := vmware.GetHandler(&a.logger, a.config, a.vaultClient)
	exporterHandler.Register(a.appRouter)

	cfg := reflect.ValueOf(a.config).Elem()

	bindAddr := cfg.FieldByName("BindAddr").Interface().(string)

	if len(bindAddr) < 1 {
		bindAddr = ":9513"
	}

	a.logger.Info("Starting server...", a.logger.String("bind_addr", bindAddr))

	wtimeout, err := time.ParseDuration(cfg.FieldByName("HTTPWriteTimeout").Interface().(string))
	if err != nil {
		a.logger.Error(err.Error())
		a.logger.Info("set default write timeout")
		wtimeout = 30 * time.Second
	}

	rtimeout, err := time.ParseDuration(cfg.FieldByName("HTTPReadTimeout").Interface().(string))
	if err != nil {
		a.logger.Error(err.Error())
		a.logger.Info("set default read timeout")
		rtimeout = 30 * time.Second
	}

	srv := &http.Server{
		Handler:      a.appRouter,
		Addr:         bindAddr,
		WriteTimeout: wtimeout,
		ReadTimeout:  rtimeout,
	}

	go func(s *http.Server) {
		if err := s.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			a.fatalServer(err)
		}
	}(srv)

	a.appSrv = srv
}

func (a *app) shutdown() {
	a.logger.Info("Shutdown Application...")
	if a.cancel != nil {
		a.cancel()
	}
	ctx, serverCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer serverCancel()
	err := a.appSrv.Shutdown(ctx)
	if err != nil {
		a.fatalServer(err)
	}
	a.wg.Wait()
	_ = a.logger.Sync()
	a.logger.Info("Application successful shutdown")
}

func (a *app) fatalServer(err error) {
	a.logger.Fatal(err.Error())
}
