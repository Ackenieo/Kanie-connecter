package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Ackenieo/ssrconnecter/cloud/broker"
	"github.com/Ackenieo/ssrconnecter/cloud/identity"
	"github.com/Ackenieo/ssrconnecter/cloud/imgw"
	"github.com/Ackenieo/ssrconnecter/cloud/memory"
	"github.com/Ackenieo/ssrconnecter/cloud/scheduler"
	"github.com/Ackenieo/ssrconnecter/cloud/vcs"
	"github.com/Ackenieo/ssrconnecter/cloud/xfer"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
	"github.com/jackc/pgx/v5/pgxpool"
)

type appConfig struct {
	ReposRoot           string
	XferDir             string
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
	BootKeyOut          string
	InMemory            bool
	DisableOpenRegister bool
	SweepInterval       time.Duration
	// Stickers maps sticker aliases to Telegram file ids ("success=ABC,...").
	Stickers string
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
	gw := imgw.NewGateway(imgw.Config{RouteDir: filepath.Join(cfg.ReposRoot, "_im_routes"), TelegramBotToken: cfg.TelegramBotToken}, imgw.Deps{
		IM:      imAdapter,
		Dir:     dir,
		Tasks:   tasks,
		Audit:   audit,
		Clock:   clock,
		Grants:  grants,
		BootKey: bootKey,
		// Empty config keeps sticker support off and the emoji fallback active.
		StickerFileIDs: imgw.ParseStickerFileIDs(cfg.Stickers),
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
				name = "attachment.bin"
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
	onRichProgress := func(ctx context.Context, taskID c.TaskID, msg c.RichMessage) {
		if imEnabled {
			_ = gw.NotifyRichProgress(ctx, taskID, msg)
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
		// Structured progress keeps the machine's presentation intent intact.
		OnTaskRichProgress: onRichProgress,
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
	if webhooks != nil {
		mux.Handle("POST "+imgw.WebhookPath, webhooks)
	}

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
