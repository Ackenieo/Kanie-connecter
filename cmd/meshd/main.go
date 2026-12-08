// Command meshd is the single-binary Machine Mesh cloud server designed to run
// comfortably on a 2-core / 2 GiB host alongside a tuned Postgres instance and
// bare Git repositories (zero cloud-side LLM).
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Ackenieo/ssrconnecter/cloud/vcs"
	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	reposRoot := flag.String("repos", "./data/repos", "bare git repositories directory")
	xferDir := flag.String("xfer-dir", envOr("MESH_XFER_DIR", "./data/xfer"), "file transfer staging directory")
	maxPacks := flag.Int("max-git-packs", vcs.DefaultMaxConcurrentPacks, "max concurrent git pack operations (2C2G guardrail)")
	dsn := flag.String("dsn", os.Getenv("DATABASE_URL"), "Postgres DSN")
	adminToken := flag.String("admin-token", os.Getenv("MESH_ADMIN_TOKEN"), "admin bearer token for meshctl REST API")
	bootKeyOut := flag.String("boot-key-out", os.Getenv("MESH_BOOT_KEY_PATH"), "optional path to write current startup private key PEM (0600)")
	inMemory := flag.Bool("inmemory", false, "run with in-memory stores instead of Postgres")
	allowOpenDefault := !strings.EqualFold(strings.TrimSpace(os.Getenv("MESH_ALLOW_OPEN_REGISTER")), "false")
	allowOpenRegister := flag.Bool("allow-open-register", allowOpenDefault, "allow key-verified machine self-registration")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	app, err := buildMeshApp(ctx, appConfig{
		ReposRoot:           *reposRoot,
		XferDir:             *xferDir,
		MaxGitPacks:         *maxPacks,
		DSN:                 *dsn,
		AdminToken:          *adminToken,
		TelegramBotToken:    os.Getenv("TELEGRAM_BOT_TOKEN"),
		MatrixHomeserver:    os.Getenv("MATRIX_HOMESERVER"),
		MatrixAccessToken:   os.Getenv("MATRIX_ACCESS_TOKEN"),
		MatrixUserID:        os.Getenv("MATRIX_USER_ID"),
		FeishuAppID:         os.Getenv("FEISHU_APP_ID"),
		FeishuAppSecret:     os.Getenv("FEISHU_APP_SECRET"),
		FeishuVerifyToken:   os.Getenv("FEISHU_VERIFICATION_TOKEN"),
		FeishuEncryptKey:    os.Getenv("FEISHU_ENCRYPT_KEY"),
		FeishuBaseURL:       os.Getenv("FEISHU_BASE_URL"),
		OneBotAPIURL:        os.Getenv("ONEBOT_API_URL"),
		OneBotAccessToken:   os.Getenv("ONEBOT_ACCESS_TOKEN"),
		OneBotSecret:        os.Getenv("ONEBOT_SECRET"),
		BootKeyOut:          *bootKeyOut,
		Stickers:            os.Getenv("TELEGRAM_STICKERS"),
		InMemory:            *inMemory,
		DisableOpenRegister: !*allowOpenRegister,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer app.close()

	app.startBackground(ctx)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           app.mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("meshd listening on %s (protocol v%d, max-git-packs=%d, postgres=%v, im=%v, boot_key_id=%s)",
		*addr, c.ProtocolVersion, *maxPacks, app.pool != nil, app.imEnabled, app.bootKey.KeyID())
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
