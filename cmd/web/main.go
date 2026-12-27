package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/config"
	"github.com/temporal-sa/temporal-demo-serverless-workspace-proof/internal/web"
)

func main() {
	temporalCfg := config.TemporalFromEnv(os.Getenv)
	queues := config.TaskQueuesFromEnv(os.Getenv)
	internalCfg := config.InternalRouteFromEnv(os.Getenv)

	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "8080"
	}

	temporalClient, err := client.NewLazyClient(temporalCfg.ClientOptions())
	if err != nil {
		log.Fatalf("create Temporal client: %v", err)
	}
	defer temporalClient.Close()

	svc := web.NewTemporalWorkflowService(temporalClient, queues)
	mux := web.NewMux(svc, temporalCfg.UI(), internalCfg.Token)

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("web listening on :%s (temporal=%s namespace=%s k8s_queue=%s lambda_queue=%s internal_auth_configured=%t)",
			port, temporalCfg.Address, temporalCfg.Namespace, queues.K8s, queues.Lambda, internalCfg.Token != "")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		if err != nil {
			log.Fatalf("http server error: %v", err)
		}
	case sig := <-sigCh:
		log.Printf("received signal %s, shutting down web server", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("http server shutdown error: %v", err)
		}
	}
}
