package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/Ackenieo/ssrconnecter/cloud/broker"
	"github.com/Ackenieo/ssrconnecter/cloud/identity"
	"github.com/Ackenieo/ssrconnecter/cloud/imgw"
	"github.com/Ackenieo/ssrconnecter/cloud/memory"
	"github.com/Ackenieo/ssrconnecter/cloud/scheduler"
	"github.com/Ackenieo/ssrconnecter/cloud/vcs"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
	"github.com/jackc/pgx/v5/pgxpool"
)

type appConfig struct {
	ReposRoot           string
	MaxGitPacks         int
	DSN                 string
	AdminToken          string
	TelegramBotToken    string
	MatrixHomeserver    string
	MatrixAccessToken   string
	MatrixUserID        string
	FeishuAppID         string
	FeishuAppSecret     string
	FeishuVerifyToken   string
	FeishuEncryptKey    string
	FeishuBaseURL       string
	OneBotAPIURL        string
	OneBotAccessToken   string
	OneBotSecret        string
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
	brokerSrv *broker.Server
	vcsSrv    *vcs.Server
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

	vcsSrv := vcs.NewServer(vcs.Config{
		ReposRoot:          cfg.ReposRoot,
		MaxConcurrentPacks: cfg.MaxGitPacks,
		Dir:                dir,
		Grants:             grants,
		Clock:              clock,
	})

	var imAdapter c.IM = fakes.NewIM()
	adapters := imAdapters(cfg)
	imEnabled := len(adapters) > 0
	var webhooks http.Handler
	if imEnabled {
		multi := imgw.NewMultiIM(adapters...)
		imAdapter = multi
		if multi.HasWebhooks() {
			webhooks = multi.WebhookHandler()
		}
	}
	gw := imgw.NewGateway(imgw.Config{TelegramBotToken: cfg.TelegramBotToken}, imgw.Deps{
		IM:  imAdapter,
		Dir: dir,
		Tasks: notifyingTaskService{
			TaskService: tasks,
			notify: func(ctx context.Context, task c.Task) {
				brokerSrv.NotifyOffer(ctx, task)
			},
		},
		Audit:  audit,
		Clock:  clock,
		Grants: grants,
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
		OnTaskProgress: onProgress,
	}, router)

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+c.RouteHealthz, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":       true,
			"protocol": c.ProtocolVersion,
			"postgres": pool != nil,
		})
	})
	brokerSrv.RegisterRoutes(mux)
	vcsSrv.RegisterRoutes(mux)
	if webhooks != nil {
		mux.Handle("POST "+imgw.WebhookPath, webhooks)
	}

	api := &apiServer{
		pool:              pool,
		dir:               dir,
		tasks:             tasks,
		broker:            brokerSrv,
		vcs:               vcsSrv,
		grants:            grants,
		audit:             audit,
		clock:             clock,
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
		brokerSrv: brokerSrv,
		vcsSrv:    vcsSrv,
		gateway:   gw,
		imEnabled: imEnabled,
		sweepInt:  sweep,
	}, nil
}

// imAdapters builds every configured IM platform adapter. Unconfigured
// platforms are skipped; Telegram stays the default when nothing is set.
func imAdapters(cfg appConfig) []imgw.PlatformAdapter {
	var adapters []imgw.PlatformAdapter
	if cfg.TelegramBotToken != "" {
		adapters = append(adapters, imgw.NewTelegram(cfg.TelegramBotToken, "", nil))
	}
	if cfg.MatrixHomeserver != "" && cfg.MatrixAccessToken != "" {
		adapters = append(adapters, imgw.NewMatrix(cfg.MatrixHomeserver, cfg.MatrixAccessToken, cfg.MatrixUserID, nil))
	}
	if cfg.FeishuAppID != "" && cfg.FeishuAppSecret != "" {
		adapters = append(adapters, imgw.NewFeishu(cfg.FeishuAppID, cfg.FeishuAppSecret, cfg.FeishuVerifyToken, cfg.FeishuEncryptKey, cfg.FeishuBaseURL, nil))
	}
	if cfg.OneBotAPIURL != "" {
		adapters = append(adapters, imgw.NewOneBot(cfg.OneBotAPIURL, cfg.OneBotAccessToken, cfg.OneBotSecret, nil))
	}
	return adapters
}

func (a *meshApp) startBackground(ctx context.Context) {
	bgCtx, cancel := context.WithCancel(ctx)
	a.bgCancel = cancel

	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		scheduler.RunLeaseSweeper(bgCtx, a.tasks, a.sweepInt)
	}()

	if a.imEnabled {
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
