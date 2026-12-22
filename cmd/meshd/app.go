package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/machine-mesh/mesh/cloud/broker"
	"github.com/machine-mesh/mesh/cloud/identity"
	"github.com/machine-mesh/mesh/cloud/imgw"
	"github.com/machine-mesh/mesh/cloud/memory"
	"github.com/machine-mesh/mesh/cloud/scheduler"
	"github.com/machine-mesh/mesh/cloud/stun"
	"github.com/machine-mesh/mesh/cloud/vcs"
	"github.com/machine-mesh/mesh/cloud/workflow"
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
	STUNAddr            string
	STUNAddr2           string
	STUNPublicHost      string
	UserQuota           int
	MetricsPublic       bool
}

type meshApp struct {
	mux        *http.ServeMux
	pool       *pgxpool.Pool
	dir        identity.Service
	tasks      c.TaskService
	mem        c.Memory
	snippets   c.SnippetStore
	imSessions c.IMSessionStore
	metrics    *c.MetricsRegistry
	stunSrv    *stun.Server
	audit      c.AuditSink
	grants     c.GrantStore
	bootKey    *bootKeyManager
	brokerSrv  *broker.Server
	vcsSrv     *vcs.Server
	xferSrv    *xfer.Server
	gateway    *imgw.Gateway
	imEnabled  bool
	sweepInt   time.Duration

	bgCancel context.CancelFunc
	wg       sync.WaitGroup
}

func buildMeshApp(ctx context.Context, cfg appConfig) (*meshApp, error) {
	clock := c.SystemClock{}
	var (
		pool     *pgxpool.Pool
		dir      identity.Service
		tasks    c.TaskService
		mem      c.Memory
		snippets c.SnippetStore
		audit    c.AuditSink
		grants   c.GrantStore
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
		tasks = scheduler.NewPostgres(pool, clock, dir, scheduler.Config{UserQuota: cfg.UserQuota})
		mem = memory.NewPostgres(pool, clock)
		var snpErr error
		snippets, snpErr = memory.NewPostgresSnippets(pool, clock)
		if snpErr != nil {
			pool.Close()
			return nil, snpErr
		}
		audit = newPGAudit(pool, clock)
		grants = newPGGrants(pool, clock)
	} else {
		dir = identity.NewInMemory()
		tasks = scheduler.NewInMemory(clock, dir, cfg.UserQuota)
		mem = memory.NewInMemory(clock)
		snippets = memory.NewInMemorySnippets(clock)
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
	var gw *imgw.Gateway
	wfDeps := workflow.Deps{
		Dir:   dir,
		Tasks: tasks,
		Clock: clock,
		OnTaskSubmitted: func(ctx context.Context, task c.Task) {
			if brokerSrv != nil {
				brokerSrv.NotifyOffer(ctx, task)
			}
		},
		OnTaskCancelled: func(ctx context.Context, task c.Task) {
			if brokerSrv != nil && task.Assigned != "" {
				_ = brokerSrv.CancelTask(ctx, task.Assigned, task.ID, "workflow cancelled via IM")
			}
		},
		OnProgress: func(ctx context.Context, runID c.WorkflowRunID, text string) {
			if imEnabled && gw != nil {
				// Best-effort debounced IM workflow progress update.
				_ = gw.NotifyWorkflowProgress(ctx, runID, text)
			}
		},
	}
	var wfSrv c.WorkflowService
	if pool != nil {
		wfSrv, err = workflow.NewPostgres(pool, wfDeps)
		if err != nil {
			pool.Close()
			return nil, err
		}
	} else {
		wfSrv = workflow.NewInMemory(wfDeps)
	}
	var imSessions c.IMSessionStore
	if pool != nil {
		imSessions = identity.NewPostgresIMSessions(pool, clock)
	} else {
		imSessions = fakes.NewIMSessions()
	}

	gw = imgw.NewGateway(imgw.Config{TelegramBotToken: cfg.TelegramBotToken}, imgw.Deps{
		IM:         imAdapter,
		Dir:        dir,
		Tasks:      tasks,
		Mem:        mem,
		IMSessions: imSessions,
		Audit:      audit,
		Clock:      clock,
		Grants:     grants,
		BootKey:    bootKey,
		Routing:    dir,
		Workflows:  wfSrv,
		OnlineFn:   func(id c.MachineID) bool { return brokerSrv != nil && brokerSrv.Broker().Online(id) },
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
		OnDocumentStaged: func(ctx context.Context, user c.User, doc c.IMDocument, r io.Reader) (c.CreateTransferResponse, error) {
			name := doc.FileName
			if name == "" {
				name = "telegram.bin"
			}
			return xferSrv.StageReader(ctx, c.CreateTransferRequest{
				CreatedBy: user.ID,
				FileName:  name,
				Size:      doc.Size,
				DstPath:   name,
			}, r)
		},
		OnXferDeliver: func(ctx context.Context, user c.User, xferID c.TransferID, machineRef, dstPath, grant string) error {
			return deliverIMTransfer(ctx, dir, xferSrv, brokerSrv, user, xferID, machineRef, dstPath, grant)
		},
	})

	onProgress := func(ctx context.Context, taskID c.TaskID, text string) {
		if imEnabled {
			// Best-effort debounced IM progress update.
			_ = gw.NotifyTaskProgress(ctx, taskID, text)
		}
	}

	metrics := c.NewMetricsRegistry("meshd", "cloud", "meshd", clock)

	var stunSrv *stun.Server
	var advertisedSTUN []string
	if cfg.STUNAddr != "" || cfg.STUNAddr2 != "" {
		if s, sErr := stun.Start(ctx, stun.Config{PrimaryAddr: cfg.STUNAddr, SecondaryAddr: cfg.STUNAddr2}); sErr != nil {
			log.Printf("warning: STUN server disabled (%v)", sErr)
		} else {
			stunSrv = s
			for _, a := range stunSrv.Addrs() {
				if cfg.STUNPublicHost != "" {
					if _, port, err := net.SplitHostPort(a); err == nil {
						advertisedSTUN = append(advertisedSTUN, net.JoinHostPort(cfg.STUNPublicHost, port))
						continue
					}
				}
				advertisedSTUN = append(advertisedSTUN, a)
			}
		}
	}

	bDeps := broker.Deps{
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
		Workflows:      wfSrv,
		Snippets:       snippets,
		Metrics:        metrics,
		STUNServers:    advertisedSTUN,
		OnTaskProgress: onProgress,
		OnTaskTerminal: gw.RecordTaskTerminal,
	}
	router := broker.NewRouter(bDeps)
	brokerSrv = broker.NewServer(bDeps, router)

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+c.RouteHealthz, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":          true,
			"protocol":    c.ProtocolVersion,
			"postgres":    pool != nil,
			"boot_key_id": bootKey.KeyID(),
			"stun_addrs":  advertisedSTUN,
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
		metrics:           metrics,
		adminToken:        cfg.AdminToken,
		devNoAuth:         cfg.InMemory && cfg.AdminToken == "",
		allowOpenRegister: !cfg.DisableOpenRegister,
		metricsPublic:     cfg.MetricsPublic,
	}
	api.registerRoutes(mux)
	api.registerObservabilityRoutes(mux)

	sweep := cfg.SweepInterval
	if sweep <= 0 {
		sweep = 5 * time.Second
	}
	app := &meshApp{
		mux:        mux,
		pool:       pool,
		dir:        dir,
		tasks:      tasks,
		mem:        mem,
		snippets:   snippets,
		imSessions: imSessions,
		metrics:    metrics,
		stunSrv:    stunSrv,
		audit:      audit,
		grants:     grants,
		bootKey:    bootKey,
		brokerSrv:  brokerSrv,
		vcsSrv:     vcsSrv,
		xferSrv:    xferSrv,
		gateway:    gw,
		imEnabled:  imEnabled,
		sweepInt:   sweep,
	}
	var qCache cachedQueueStats
	metrics.SetProviders(
		func() c.QueueSnapshot {
			qCtx, qCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer qCancel()
			qs := qCache.get(qCtx, app.queryTaskQueueStats)
			outD, outC, _, _ := router.QueueAndSessionStats()
			qs.OutboundQueueDepth = outD
			qs.OutboundQueueCap = outC
			return qs
		},
		func() c.ActiveSessionsSnapshot {
			_, _, onlineM, consoles := router.QueueAndSessionStats()
			tunnels := router.ActiveTunnelSnapshots()
			sCtx, sCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer sCancel()
			imCount := app.countActiveIMSessions(sCtx)
			return c.ActiveSessionsSnapshot{
				OnlineMachines:   onlineM,
				ActiveP2PTunnels: len(tunnels),
				ActiveConsoles:   consoles,
				ActiveIMSessions: imCount,
				Tunnels:          tunnels,
			}
		},
		func() string { return "online" },
	)
	_ = strconv.Itoa
	return app, nil
}

func resolveMachineByRef(ctx context.Context, dir c.Directory, ref string) (c.Machine, error) {
	machines, err := dir.Machines(ctx)
	if err != nil {
		return c.Machine{}, err
	}
	var matches []c.Machine
	for _, m := range machines {
		if string(m.ID) == ref {
			return m, nil
		}
		if strings.EqualFold(m.Name, ref) {
			matches = append(matches, m)
		}
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) > 1 {
		return c.Machine{}, c.Errorf(c.CodeInvalidArgument, "ambiguous machine name %q; use machine id", ref)
	}
	return c.Machine{}, c.Errorf(c.CodeNotFound, "machine %q not found", ref)
}

func deliverIMTransfer(
	ctx context.Context,
	dir c.Directory,
	xferSrv *xfer.Server,
	brokerSrv *broker.Server,
	user c.User,
	xferID c.TransferID,
	machineRef, dstPath, grant string,
) error {
	if brokerSrv == nil || xferSrv == nil {
		return c.Errorf(c.CodeUnavailable, "file transfer delivery unavailable")
	}
	target, err := resolveMachineByRef(ctx, dir, machineRef)
	if err != nil {
		return err
	}
	if target.Revoked {
		return c.Errorf(c.CodeDenied, "machine %s is revoked", target.ID)
	}
	if !c.CanDispatch(user, target) {
		return c.Errorf(c.CodeDenied, "forbidden on machine %s", target.ID)
	}
	rec, err := xferSrv.VerifyGrant(ctx, xferID, "download", grant)
	if err != nil {
		return err
	}
	done, err := brokerSrv.DispatchXferOffer(ctx, target.ID, c.XferOffer{
		Transfer:       xferID,
		Direction:      "download",
		Path:           dstPath,
		Grant:          grant,
		ExpectedSHA256: rec.SHA256,
		ExpectedSize:   rec.Size,
	})
	if err != nil {
		return err
	}
	if done.Error != nil {
		return done.Error
	}
	_ = xferSrv.MarkDelivered(ctx, xferID)
	return nil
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
	if a.snippets != nil {
		a.wg.Add(1)
		go func() {
			defer a.wg.Done()
			memory.RunSnippetGC(bgCtx, a.snippets, 2*time.Minute)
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
	if a.stunSrv != nil {
		_ = a.stunSrv.Close()
	}
	a.wg.Wait()
	if a.pool != nil {
		a.pool.Close()
	}
}
