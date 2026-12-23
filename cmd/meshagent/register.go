package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/daemon"
	"github.com/machine-mesh/mesh/machine/tunnel"
)

const identityFileName = "machine.json"

type savedIdentity struct {
	MachineID c.MachineID `json:"machine_id"`
	Name      string      `json:"name"`
	Token     string      `json:"token"`
}

type registerOpts struct {
	CloudURL       string
	RegisterURL    string
	WorkDir        string
	Name           string
	Owner          c.UserID
	Token          string
	KeyFile        string
	ExtraCaps      []string
	HTTPClient     *http.Client
	WaitForNetwork bool
	RetryBase      time.Duration
	RetryMax       time.Duration
	SleepFunc      func(context.Context, time.Duration) error
}

func deriveRegisterURL(cloudURL string) string {
	return deriveHTTPURL(cloudURL, c.RouteMachineSelfRegister)
}

func deriveChallengeURL(regURL, cloudURL string) string {
	if strings.TrimSpace(regURL) != "" {
		if u := deriveHTTPURL(regURL, c.RouteMachineChallenge); u != "" {
			return u
		}
	}
	return deriveHTTPURL(cloudURL, c.RouteMachineChallenge)
}

func deriveHTTPURL(rawURL, targetPath string) string {
	if strings.TrimSpace(rawURL) == "" {
		return ""
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	switch u.Scheme {
	case "wss":
		u.Scheme = "https"
	case "ws":
		u.Scheme = "http"
	}
	u.Path = targetPath
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

func resolveMachineIdentity(ctx context.Context, opts registerOpts) (savedIdentity, error) {
	if tok := strings.TrimSpace(opts.Token); tok != "" {
		return savedIdentity{Token: tok}, nil
	}

	identityPath := filepath.Join(opts.WorkDir, identityFileName)
	if id, ok, err := readSavedIdentity(identityPath); err != nil {
		return savedIdentity{}, err
	} else if ok {
		return id, nil
	}

	regURL := strings.TrimSpace(opts.RegisterURL)
	if regURL == "" {
		regURL = deriveRegisterURL(opts.CloudURL)
	}
	if regURL == "" {
		return savedIdentity{}, c.Errorf(c.CodeInvalidArgument, "cannot derive register url from cloud url")
	}

	ks := daemon.NewKeyStore(opts.WorkDir, opts.KeyFile)
	chURL := deriveChallengeURL(regURL, opts.CloudURL)
	if !opts.WaitForNetwork {
		return attemptSelfRegister(ctx, opts, ks, chURL, regURL, identityPath)
	}

	backoff := opts.RetryBase
	if backoff <= 0 {
		backoff = 2 * time.Second
	}
	maxBackoff := opts.RetryMax
	if maxBackoff < backoff {
		maxBackoff = 30 * time.Second
	}
	sleepFn := opts.SleepFunc
	if sleepFn == nil {
		sleepFn = sleepContext
	}

	for {
		id, err := attemptSelfRegister(ctx, opts, ks, chURL, regURL, identityPath)
		if err == nil {
			return id, nil
		}
		if !c.IsCode(err, c.CodeUnavailable) || ctx.Err() != nil {
			return savedIdentity{}, err
		}
		log.Printf("meshagent waiting for server/network before registration: %v (retrying in %s)", err, backoff)
		if sleepErr := sleepFn(ctx, backoff); sleepErr != nil {
			return savedIdentity{}, sleepErr
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return c.Errorf(c.CodeCancelled, "registration wait cancelled: %v", ctx.Err())
	case <-t.C:
		return nil
	}
}

func attemptSelfRegister(ctx context.Context, opts registerOpts, ks *daemon.KeyStore, chURL, regURL, identityPath string) (savedIdentity, error) {
	ch, err := fetchBootChallenge(ctx, opts.HTTPClient, chURL)
	if err != nil {
		return savedIdentity{}, err
	}
	plain, err := ks.DecryptChallenge(ch)
	if err != nil {
		return savedIdentity{}, err
	}

	var authPub, authProof []byte
	if wd := strings.TrimSpace(opts.WorkDir); wd != "" {
		if ec, cErr := tunnel.LoadOrCreateCert(filepath.Join(wd, daemon.PeerIdentityFileName)); cErr == nil {
			authPub = ec.PublicKey()
			authProof = c.SignMachineKeyProof(ec.PrivateKey())
		}
	}
	reqBody := c.SelfRegisterMachineRequest{
		Name:               resolveMachineName(opts.Name),
		Owner:              opts.Owner,
		Shared:             true,
		Capabilities:       mergeCapabilities(opts.ExtraCaps),
		ChallengeID:        ch.ChallengeID,
		ChallengePlaintext: plain,
		AuthPubKey:         authPub,
		AuthKeyProof:       authProof,
	}
	regResp, err := postSelfRegister(ctx, opts.HTTPClient, regURL, reqBody)
	if err != nil {
		return savedIdentity{}, err
	}

	tok := strings.TrimSpace(regResp.Token)
	if tok == "" {
		return savedIdentity{}, c.Errorf(c.CodeInternal, "self-register response missing token")
	}

	id := savedIdentity{
		MachineID: regResp.Machine.ID,
		Name:      regResp.Machine.Name,
		Token:     tok,
	}
	if err := saveIdentityFile(opts.WorkDir, identityPath, id); err != nil {
		return savedIdentity{}, err
	}
	return id, nil
}

func readSavedIdentity(path string) (savedIdentity, bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return savedIdentity{}, false, nil
		}
		return savedIdentity{}, false, c.Errorf(c.CodeInternal, "read machine identity: %v", err)
	}
	var id savedIdentity
	if err := json.Unmarshal(raw, &id); err != nil {
		return savedIdentity{}, false, nil
	}
	id.Token = strings.TrimSpace(id.Token)
	if id.Token == "" {
		return savedIdentity{}, false, nil
	}
	return id, true, nil
}

func resolveMachineName(explicit string) string {
	if name := strings.TrimSpace(explicit); name != "" {
		return name
	}
	if host, err := os.Hostname(); err == nil {
		if name := strings.TrimSpace(host); name != "" {
			return name
		}
	}
	return "machine"
}

func mergeCapabilities(extra []string) []string {
	caps := []string{"os:" + runtime.GOOS}
	for _, capName := range extra {
		if t := strings.TrimSpace(capName); t != "" && !slices.Contains(caps, t) {
			caps = append(caps, t)
		}
	}
	return caps
}

func fetchBootChallenge(ctx context.Context, client *http.Client, chURL string) (c.BootKeyChallenge, error) {
	var out c.BootKeyChallenge
	if strings.TrimSpace(chURL) == "" {
		return out, c.Errorf(c.CodeInvalidArgument, "cannot derive boot challenge url")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, chURL, nil)
	if err != nil {
		return out, c.Errorf(c.CodeInvalidArgument, "build challenge request: %v", err)
	}
	req.Header.Set("Accept", "application/json")
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return out, c.Errorf(c.CodeUnavailable, "boot challenge request failed: %v", err)
	}
	defer resp.Body.Close()
	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return out, c.Errorf(c.CodeUnavailable, "read boot challenge response: %v", err)
	}
	if resp.StatusCode >= http.StatusBadRequest {
		var wireErr c.Error
		if json.Unmarshal(rawResp, &wireErr) == nil && wireErr.Code != "" {
			return out, &wireErr
		}
		return out, c.Errorf(c.CodeFromHTTP(resp.StatusCode), "%s", resp.Status)
	}
	if err := json.Unmarshal(rawResp, &out); err != nil {
		return out, c.Errorf(c.CodeInternal, "decode boot challenge response: %v", err)
	}
	return out, nil
}

func postSelfRegister(ctx context.Context, client *http.Client, regURL string, reqBody c.SelfRegisterMachineRequest) (c.RegisterMachineResponse, error) {
	var out c.RegisterMachineResponse
	rawReq, err := json.Marshal(reqBody)
	if err != nil {
		return out, c.Errorf(c.CodeInvalidArgument, "marshal register request: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, regURL, bytes.NewReader(rawReq))
	if err != nil {
		return out, c.Errorf(c.CodeInvalidArgument, "build register request: %v", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")

	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return out, c.Errorf(c.CodeUnavailable, "self-register request failed: %v", err)
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return out, c.Errorf(c.CodeUnavailable, "read self-register response: %v", err)
	}
	if resp.StatusCode >= http.StatusBadRequest {
		var wireErr c.Error
		if json.Unmarshal(rawResp, &wireErr) == nil && wireErr.Code != "" {
			return out, &wireErr
		}
		msg := strings.TrimSpace(string(rawResp))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		if msg == "" {
			msg = resp.Status
		}
		return out, c.Errorf(c.CodeFromHTTP(resp.StatusCode), "%s", msg)
	}
	if err := json.Unmarshal(rawResp, &out); err != nil {
		return out, c.Errorf(c.CodeInternal, "decode self-register response: %v", err)
	}
	return out, nil
}

func saveIdentityFile(workDir, identityPath string, id savedIdentity) error {
	dir := workDir
	if dir == "" {
		dir = "."
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return c.Errorf(c.CodeInternal, "create workdir: %v", err)
	}
	raw, err := json.MarshalIndent(id, "", "  ")
	if err != nil {
		return c.Errorf(c.CodeInternal, "marshal machine identity: %v", err)
	}
	raw = append(raw, '\n')

	tmp, err := os.CreateTemp(dir, "machine-*.json.tmp")
	if err != nil {
		return c.Errorf(c.CodeInternal, "create temp identity file: %v", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return c.Errorf(c.CodeInternal, "write identity file: %v", err)
	}
	if err := tmp.Close(); err != nil {
		return c.Errorf(c.CodeInternal, "close identity file: %v", err)
	}
	if err := os.Rename(tmpPath, identityPath); err != nil {
		return c.Errorf(c.CodeInternal, "persist machine identity: %v", err)
	}
	cleanup = false
	return nil
}
