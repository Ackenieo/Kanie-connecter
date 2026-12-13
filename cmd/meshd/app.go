package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"path/filepath"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/machine-mesh/mesh/cloud/broker"
	"github.com/machine-mesh/mesh/cloud/identity"
	"github.com/machine-mesh/mesh/cloud/imgw"
	"github.com/machine-mesh/mesh/cloud/memory"
	"github.com/machine-mesh/mesh/cloud/scheduler"
	"github.com/machine-mesh/mesh/cloud/vcs"
	"github.com/machine-mesh/mesh/cloud/xfer"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

type appConfig struct {
	ReposRoot           string
	XferDir             string
	MaxGitPacks         int
	DSN                 string
	AdminToken          string
	TelegramBotToken    string
	BootKeyOut          string
	InMemory            bool
	DisableOpenRegister bool
	SweepInterval       time.Duration
}

type meshApp struct {
	mux       *http.ServeMux
	pool      *pgxpool.Pool
	dir       identity.Service
	tasks     c.TaskService
	mem       c.Memory
	audit     c.AuditSink
	grants    c.GrantStore
	bootKey   *bootKeyManager
	brokerSrv *broker.Server
	vcsSrv    *vcs.Server
	xferSrv   *xfer.Server
	gateway   *imgw.Gateway
	imEnabled bool
	sweepInt  time.Duration

	bgCancel context.CancelFunc
	wg       sync.WaitGroup
}

func buildMeshApp(ctx context.Context, cfg appConfig) (*meshApp, error) {
	clock := c.SystemClock{}
	var (
		pool   *pgxpool.Pool
		dir    identity.Service
		tasks  c.TaskService
		mem    c.Memory
		audit  c.AuditSink
		grants c.GrantStore
	)

	var brokerSrv *broker.Server
	onRevoke := func(id c.MachineID) {
		if brokerSrv != nil {
			brokerSrv.Revoke(id, "machine revoked")
		}
	}

	if cfg.DSN != "" && !cfg.InMemory {
		pcfg, err := pgxpool.ParseConfig(cfg.DSN)
		if err != nil {
			return nil, fmt.Errorf("meshd parse dsn: %w", err)
		}
		pcfg.MaxConns = 20
		pool, err = pgxpool.NewWithConfig(ctx, pcfg)
		if err != nil {
			return nil, fmt.Errorf("meshd connect postgres: %w", err)
		}
		if err := runMigrations(ctx, pool); err != nil {
			pool.Close()
			return nil, err
		}
		dir = identity.NewPostgres(pool, clock, onRevoke)
		tasks = scheduler.NewPostgres(pool, clock, dir, scheduler.Config{UserQuota: c.DefaultUserQuota})
		mem = memory.NewPostgres(pool, clock)
		audit = newPGAudit(pool, clock)
		grants = newPGGrants(pool, clock)
	} else {
		dir = identity.NewInMemory()
		tasks = scheduler.NewInMemory(clock, dir, c.DefaultUserQuota)
		mem = memory.NewInMemory(clock)
		audit = fakes.NewAudit(clock)
		grants = fakes.NewGrantStore(clock)
	}

	bootKey, err := newBootKeyManager(clock, dir)
	if err != nil {
		if pool != nil {
			pool.Close()
		}
		return nil, err
	}
	if err := bootKey.WritePrivateKeyFile(cfg.BootKeyOut); err != nil {
		if pool != nil {
			pool.Close()
		}
		return nil, err
	}

	vcsSrv := vcs.NewServer(vcs.Config{
		ReposRoot:          cfg.ReposRoot,
		MaxConcurrentPacks: cfg.MaxGitPacks,
		Dir:                dir,
		Grants:             grants,
		Clock:              clock,
	})
	xferDir := cfg.XferDir
	if xferDir == "" {
		xferDir = filepath.Join(cfg.ReposRoot, "_xfer")
	}
	xferSrv, err := xfer.NewServer(xfer.Config{
		RootDir: xferDir,
		Clock:   clock,
		Audit:   audit,
	}, pool)
	if err != nil {
		if pool != nil {
			pool.Close()
		}
		return nil, err
	}

	var imAdapter c.IM = fakes.NewIM()
	imEnabled := cfg.TelegramBotToken != ""
	if imEnabled {
		imAdapter = imgw.NewTelegram(cfg.TelegramBotToken, "", nil)
	}
	gw := imgw.NewGateway(imgw.Config{TelegramBotToken: cfg.TelegramBotToken}, imgw.Deps{
		IM:      imAdapter,
		Dir:     dir,
		Tasks:   tasks,
		Audit:   audit,
		Clock:   clock,
		Grants:  grants,
		BootKey: bootKey,
		OnTaskSubmitted: func(ctx context.Context, task c.Task) {
			if brokerSrv != nil {
				brokerSrv.NotifyOffer(ctx, task)
			}
		},
		OnTaskCancelled: func(ctx context.Context, task c.Task) {
			if brokerSrv != nil && task.Assigned != "" {
				_ = brokerSrv.CancelTask(ctx, task.Assigned, task.ID, "cancelled via IM")
			}
		},
	})

	onProgress := func(ctx context.Context, taskID c.TaskID, text string) {
		if imEnabled {
			// Best-effort debounced IM progress update.
			_ = gw.NotifyTaskProgress(ctx, taskID, text)
		}
	}

	router := broker.NewRouter(broker.Deps{
		Dir:            dir,
		Tasks:          tasks,
		Mem:            mem,
		Audit:          audit,
		Clock:          clock,
		Grants:         grants,
		Confirm:        gw,
		VCS:            vcsSrv,
		BootKey:        bootKey,
		Xfer:           xferSrv,
		OnTaskProgress: onProgress,
	})
	brokerSrv = broker.NewServer(broker.Deps{
		Dir:            dir,
		Tasks:          tasks,
		Mem:            mem,
		Audit:          audit,
		Clock:          clock,
		Grants:         grants,
		Confirm:        gw,
		VCS:            vcsSrv,
		BootKey:        bootKey,
		Xfer:           xferSrv,
		OnTaskProgress: onProgress,
	}, router)

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+c.RouteHealthz, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":          true,
			"protocol":    c.ProtocolVersion,
			"postgres":    pool != nil,
			"boot_key_id": bootKey.KeyID(),
		})
	})
	brokerSrv.RegisterRoutes(mux)
	vcsSrv.RegisterRoutes(mux)

	api := &apiServer{
		pool:              pool,
		dir:               dir,
		tasks:             tasks,
		broker:            brokerSrv,
		vcs:               vcsSrv,
		xfer:              xferSrv,
		grants:            grants,
		audit:             audit,
		clock:             clock,
		bootKey:           bootKey,
		gateway:           gw,
		adminToken:        cfg.AdminToken,
		devNoAuth:         cfg.InMemory && cfg.AdminToken == "",
		allowOpenRegister: !cfg.DisableOpenRegister,
	}
	api.registerRoutes(mux)

	sweep := cfg.SweepInterval
	if sweep <= 0 {
		sweep = 5 * time.Second
	}
	return &meshApp{
		mux:       mux,
		pool:      pool,
		dir:       dir,
		tasks:     tasks,
		mem:       mem,
		audit:     audit,
		grants:    grants,
		bootKey:   bootKey,
		brokerSrv: brokerSrv,
		vcsSrv:    vcsSrv,
		xferSrv:   xferSrv,
		gateway:   gw,
		imEnabled: imEnabled,
		sweepInt:  sweep,
	}, nil
}

func (a *meshApp) startBackground(ctx context.Context) {
	bgCtx, cancel := context.WithCancel(ctx)
	a.bgCancel = cancel

	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		scheduler.RunLeaseSweeper(bgCtx, a.tasks, a.sweepInt)
	}()
	if a.xferSrv != nil {
		a.wg.Add(1)
		go func() {
			defer a.wg.Done()
			a.xferSrv.RunGC(bgCtx, 10*time.Minute)
		}()
	}

	if a.imEnabled {
		a.wg.Add(1)
		go func() {
			defer a.wg.Done()
			bCtx, bCancel := context.WithTimeout(bgCtx, 30*time.Second)
			defer bCancel()
			sent := a.gateway.BroadcastBootKey(bCtx)
			log.Printf("boot key broadcast to IM complete (key_id=%s, chats=%d)", a.bootKey.KeyID(), sent)
		}()
		a.wg.Add(1)
		go func() {
			defer a.wg.Done()
			_ = a.gateway.Run(bgCtx)
		}()
	}
}

func (a *meshApp) close() {
	if a.bgCancel != nil {
		a.bgCancel()
	}
	a.brokerSrv.Close()
	a.wg.Wait()
	if a.pool != nil {
		a.pool.Close()
	}
}
