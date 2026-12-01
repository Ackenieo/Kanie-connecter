// Command meshd is the single-binary Machine Mesh cloud server designed to run
// comfortably on a 2-core / 2 GiB host alongside a tuned Postgres instance and
// bare Git repositories (zero cloud-side LLM).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/machine-mesh/mesh/cloud/broker"
	"github.com/machine-mesh/mesh/cloud/identity"
	"github.com/machine-mesh/mesh/cloud/imgw"
	"github.com/machine-mesh/mesh/cloud/memory"
	"github.com/machine-mesh/mesh/cloud/scheduler"
	"github.com/machine-mesh/mesh/cloud/vcs"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	reposRoot := flag.String("repos", "./data/repos", "bare git repositories directory")
	maxPacks := flag.Int("max-git-packs", vcs.DefaultMaxConcurrentPacks, "max concurrent git pack operations (2C2G guardrail)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	clock := c.SystemClock{}
	dir := identity.NewInMemory()
	tasks := scheduler.NewInMemory(clock, dir, c.DefaultUserQuota)
	mem := memory.NewInMemory(clock)
	audit := fakes.NewAudit(clock)
	router := fakes.NewBroker(dir, tasks, audit)

	brokerSrv := broker.NewServer(broker.Deps{
		Dir: dir, Tasks: tasks, Mem: mem, Audit: audit, Clock: clock,
	}, router)
	vcsSrv := vcs.NewServer(vcs.Config{ReposRoot: *reposRoot, MaxConcurrentPacks: *maxPacks})
	_ = imgw.NewGateway(imgw.Config{TelegramBotToken: os.Getenv("TELEGRAM_BOT_TOKEN")}, imgw.Deps{
		IM: fakes.NewIM(), Dir: dir, Tasks: tasks, Audit: audit, Clock: clock,
	})

	go scheduler.RunLeaseSweeper(ctx, tasks, 5*time.Second)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":       true,
			"protocol": c.ProtocolVersion,
		})
	})
	brokerSrv.RegisterRoutes(mux)
	vcsSrv.RegisterRoutes(mux)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("meshd listening on %s (protocol v%d, max-git-packs=%d)", *addr, c.ProtocolVersion, *maxPacks)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
