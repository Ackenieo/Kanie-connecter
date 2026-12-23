package main

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"strings"
	"unicode/utf16"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
)

type cmdRunner func(ctx context.Context, name string, args ...string) ([]byte, error)

type serviceSpec struct {
	OS            string
	Name          string
	BinaryPath    string
	ConfigPath    string
	WorkDir       string
	LogFile       string
	Trigger       string // "boot" or "logon"
	RunAsUser     string
	RunAsPassword string
	SystemScope   bool
}

func defaultCmdRunner(ctx context.Context, name string, args ...string) ([]byte, error) {
	return exec.CommandContext(ctx, name, args...).CombinedOutput()
}

func defaultServiceName(goos string) string {
	switch goos {
	case "windows":
		return "MachineMeshAgent"
	case "darwin":
		return "com.machinemesh.agent"
	default:
		return "meshagent"
	}
}

func runServiceCmd(ctx context.Context, args []string, out io.Writer) error {
	home, _ := os.UserHomeDir()
	return runServiceCmdWith(ctx, args, out, runtime.GOOS, home, defaultCmdRunner)
}

func runServiceCmdWith(ctx context.Context, args []string, out io.Writer, goos, homeDir string, runner cmdRunner) error {
	if runner == nil {
		runner = defaultCmdRunner
	}
	if len(args) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "usage: meshagent service <install|uninstall|start|stop|status> [flags]")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "install":
		return runServiceInstall(ctx, rest, out, goos, homeDir, runner)
	case "uninstall", "start", "stop", "status":
		return runServiceLifecycle(ctx, sub, rest, out, goos, homeDir, runner)
	default:
		return c.Errorf(c.CodeInvalidArgument, "unknown service subcommand %q (expected install|uninstall|start|stop|status)", sub)
	}
}

func runServiceInstall(ctx context.Context, args []string, out io.Writer, goos, homeDir string, runner cmdRunner) error {
	fs := flag.NewFlagSet("service install", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	cloudURL := fs.String("cloud", "ws://127.0.0.1:8080/v1/machine/connect", "meshd WebSocket URL")
	vcsURL := fs.String("vcs", "", "meshd Git Smart-HTTP base URL")
	xferURL := fs.String("xfer", "", "meshd file transfer HTTP base URL")
	registerURL := fs.String("register-url", "", "meshd machine self-register URL")
	inMemory := fs.Bool("inmemory", false, "use in-memory workspace")
	workDir := fs.String("workdir", "./data/agent", "local workspaces directory")
	fsRoots := fs.String("fs-roots", "", "comma-separated allowed filesystem roots")
	name := fs.String("name", "", "machine name")
	owner := fs.String("owner", "", "optional owner user id")
	token := fs.String("token", os.Getenv("MESH_MACHINE_TOKEN"), "machine bearer token")
	keyFile := fs.String("key", os.Getenv("MESH_KEY_FILE"), "server startup private key file")
	prov := fs.String("provider", "claude", "authority agent CLI provider")
	clis := fs.String("clis", "", "comma-separated available CLIs")
	maxTasks := fs.Int("max-tasks", 2, "maximum concurrent tasks")
	caps := fs.String("caps", "", "comma-separated extra capabilities")
	configPath := fs.String("config", "", "agent.json path (defaults to <workdir>/agent.json)")
	logFile := fs.String("log-file", "", "rotating log file path (defaults to <workdir>/meshagent.log)")
	binPath := fs.String("bin", "", "meshagent executable path")
	svcName := fs.String("service-name", "", "OS service/task name")
	trigger := fs.String("trigger", "boot", "startup trigger: boot|logon")
	sysScope := fs.Bool("system", false, "install as system-wide service (linux systemd)")
	runAsUser := fs.String("run-as-user", "", "OS user account to run the service as")
	runAsPass := fs.String("run-as-password", "", "OS user password (Windows boot trigger)")
	skipRegister := fs.Bool("skip-register", false, "skip immediate registration if machine.json is absent")
	noStart := fs.Bool("no-start", false, "install without starting immediately")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}

	trig := strings.ToLower(strings.TrimSpace(*trigger))
	if trig != "boot" && trig != "logon" {
		return c.Errorf(c.CodeInvalidArgument, "invalid -trigger %q (expected boot|logon)", *trigger)
	}

	cfg, err := normalizeAgentConfig(agentConfig{
		CloudURL:    strings.TrimSpace(*cloudURL),
		VCSURL:      strings.TrimSpace(*vcsURL),
		XferURL:     strings.TrimSpace(*xferURL),
		RegisterURL: strings.TrimSpace(*registerURL),
		InMemory:    *inMemory,
		WorkDir:     strings.TrimSpace(*workDir),
		FSRoots:     splitCaps(*fsRoots),
		Name:        strings.TrimSpace(*name),
		Owner:       c.UserID(strings.TrimSpace(*owner)),
		KeyFile:     strings.TrimSpace(*keyFile),
		Provider:    strings.TrimSpace(*prov),
		CLIs:        strings.TrimSpace(*clis),
		MaxTasks:    *maxTasks,
		Caps:        splitCaps(*caps),
		LogFile:     strings.TrimSpace(*logFile),
		Env:         captureServiceEnv(),
	})
	if err != nil {
		return err
	}
	if cfg.LogFile == "" {
		cfg.LogFile = filepath.Join(cfg.WorkDir, "meshagent.log")
	}

	cfgFile := strings.TrimSpace(*configPath)
	if cfgFile == "" {
		cfgFile = filepath.Join(cfg.WorkDir, agentConfigFileName)
	} else {
		cfgFile, err = filepath.Abs(cfgFile)
		if err != nil {
			return c.Errorf(c.CodeInvalidArgument, "resolve config path: %v", err)
		}
	}

	exe, err := resolveServiceBinary(*binPath)
	if err != nil {
		return err
	}
	if err := saveAgentConfig(cfgFile, cfg); err != nil {
		return err
	}
	if err := ensureServiceIdentity(ctx, cfg, strings.TrimSpace(*token), *skipRegister); err != nil {
		return err
	}

	sName := strings.TrimSpace(*svcName)
	if sName == "" {
		sName = defaultServiceName(goos)
	}
	runUser := strings.TrimSpace(*runAsUser)
	if goos == "windows" && runUser == "" {
		if u, uErr := user.Current(); uErr == nil {
			runUser = u.Username
		}
	}
	spec := serviceSpec{
		OS:            goos,
		Name:          sName,
		BinaryPath:    exe,
		ConfigPath:    cfgFile,
		WorkDir:       cfg.WorkDir,
		LogFile:       cfg.LogFile,
		Trigger:       trig,
		RunAsUser:     runUser,
		RunAsPassword: *runAsPass,
		SystemScope:   *sysScope,
	}
	if err := installOSService(ctx, spec, homeDir, !*noStart, runner); err != nil {
		return err
	}
	fmt.Fprintf(out, "installed service %q (%s, trigger=%s, config=%s, log=%s)\n", spec.Name, goos, spec.Trigger, spec.ConfigPath, spec.LogFile)
	return nil
}

func resolveServiceBinary(explicit string) (string, error) {
	p := strings.TrimSpace(explicit)
	if p == "" {
		exe, err := os.Executable()
		if err != nil {
			return "", c.Errorf(c.CodeInternal, "resolve current executable: %v", err)
		}
		p = exe
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", c.Errorf(c.CodeInvalidArgument, "resolve binary path: %v", err)
	}
	return abs, nil
}

func ensureServiceIdentity(ctx context.Context, cfg agentConfig, tok string, skipRegister bool) error {
	idPath := filepath.Join(cfg.WorkDir, identityFileName)
	if tok != "" {
		return saveIdentityFile(cfg.WorkDir, idPath, savedIdentity{
			Name:  resolveMachineName(cfg.Name),
			Token: tok,
		})
	}
	if _, ok, err := readSavedIdentity(idPath); err != nil {
		return err
	} else if ok {
		return nil
	}
	if skipRegister {
		return nil
	}
	effProv, availCLIs, _ := resolveProviderAndCLIs(cfg.CLIs, cfg.Provider, provider.DetectAvailableCLIs, provider.IsCLIAvailable)
	availIDEs := provider.DetectAvailableIDEs()
	_, err := resolveMachineIdentity(ctx, registerOpts{
		CloudURL:    cfg.CloudURL,
		RegisterURL: cfg.RegisterURL,
		WorkDir:     cfg.WorkDir,
		Name:        cfg.Name,
		Owner:       cfg.Owner,
		KeyFile:     cfg.KeyFile,
		ExtraCaps:   appendRuntimeCaps(cfg.Caps, effProv, availCLIs, availIDEs),
	})
	return err
}

func runServiceLifecycle(ctx context.Context, action string, args []string, out io.Writer, goos, homeDir string, runner cmdRunner) error {
	fs := flag.NewFlagSet("service "+action, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	svcName := fs.String("service-name", "", "OS service/task name")
	sysScope := fs.Bool("system", false, "operate on system-wide systemd unit (linux)")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}
	name := strings.TrimSpace(*svcName)
	if name == "" {
		name = defaultServiceName(goos)
	}
	spec := serviceSpec{OS: goos, Name: name, SystemScope: *sysScope}

	switch goos {
	case "windows":
		return runWindowsLifecycle(ctx, action, spec, out, runner)
	case "linux":
		return runLinuxLifecycle(ctx, action, spec, homeDir, out, runner)
	case "darwin":
		return runDarwinLifecycle(ctx, action, spec, homeDir, out, runner)
	default:
		return c.Errorf(c.CodeInvalidArgument, "unsupported OS %q", goos)
	}
}

func installOSService(ctx context.Context, spec serviceSpec, homeDir string, startNow bool, runner cmdRunner) error {
	switch spec.OS {
	case "windows":
		return installWindowsTask(ctx, spec, startNow, runner)
	case "linux":
		return installSystemdService(ctx, spec, homeDir, startNow, runner)
	case "darwin":
		return installLaunchdService(ctx, spec, homeDir, runner)
	default:
		return c.Errorf(c.CodeInvalidArgument, "unsupported OS %q", spec.OS)
	}
}

const windowsRunRegKey = `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`

func psSingleQuote(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

func windowsHiddenStartScript(bin, cfg, wd string) string {
	return fmt.Sprintf("Start-Process -WindowStyle Hidden -FilePath '%s' -ArgumentList 'watchdog','-config','%s' -WorkingDirectory '%s'",
		psSingleQuote(bin), psSingleQuote(cfg), psSingleQuote(wd))
}

func windowsLogonRunValue(spec serviceSpec) string {
	script := windowsHiddenStartScript(spec.BinaryPath, spec.ConfigPath, spec.WorkDir)
	return fmt.Sprintf(`powershell.exe -NoProfile -NonInteractive -WindowStyle Hidden -Command "%s"`,
		strings.ReplaceAll(script, `"`, `\"`))
}

func extractRegSZValue(regOutput string) string {
	for _, line := range strings.Split(regOutput, "\n") {
		if idx := strings.Index(line, "REG_SZ"); idx >= 0 {
			return strings.TrimSpace(line[idx+len("REG_SZ"):])
		}
	}
	return ""
}

func extractWindowsStartScript(cmdLine string) string {
	idx := strings.Index(cmdLine, "-Command ")
	if idx < 0 {
		return ""
	}
	script := strings.TrimSpace(cmdLine[idx+len("-Command "):])
	if len(script) >= 2 && script[0] == '"' && script[len(script)-1] == '"' {
		script = script[1 : len(script)-1]
	}
	return strings.ReplaceAll(script, `\"`, `"`)
}

func stopOtherWindowsAgentProcesses(ctx context.Context, runner cmdRunner) ([]byte, error) {
	// Kill watchdog processes before daemon processes so they cannot race-respawn,
	// and never touch IDE mcp-stdio helper processes.
	cmd := fmt.Sprintf(
		"$self = %d; $procs = @(Get-CimInstance Win32_Process -Filter \"Name='meshagent.exe'\" -ErrorAction SilentlyContinue | Where-Object { $_.ProcessId -ne $self -and $_.CommandLine -notmatch 'mcp-stdio' -and ($_.CommandLine -match '\\bwatchdog\\b' -or $_.CommandLine -match '-config') }); $procs | Where-Object { $_.CommandLine -match '\\bwatchdog\\b' } | ForEach-Object { Stop-Process -Force -Id $_.ProcessId -ErrorAction SilentlyContinue }; $procs | Where-Object { $_.CommandLine -notmatch '\\bwatchdog\\b' } | ForEach-Object { Stop-Process -Force -Id $_.ProcessId -ErrorAction SilentlyContinue }",
		os.Getpid(),
	)
	return runner(ctx, "powershell.exe", "-NoProfile", "-Command", cmd)
}

func installWindowsTask(ctx context.Context, spec serviceSpec, startNow bool, runner cmdRunner) error {
	if spec.Trigger == "logon" {
		if out, err := runner(ctx, "reg", "add", windowsRunRegKey, "/v", spec.Name, "/t", "REG_SZ", "/d", windowsLogonRunValue(spec), "/f"); err != nil {
			return c.Errorf(c.CodeInternal, "reg add Run key failed: %v (%s)", err, strings.TrimSpace(string(out)))
		}
		if startNow {
			_, _ = stopOtherWindowsAgentProcesses(ctx, runner) // best-effort cleanup of stale daemons
			script := windowsHiddenStartScript(spec.BinaryPath, spec.ConfigPath, spec.WorkDir)
			if out, err := runner(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-WindowStyle", "Hidden", "-Command", script); err != nil {
				return c.Errorf(c.CodeInternal, "start meshagent failed: %v (%s)", err, strings.TrimSpace(string(out)))
			}
		}
		return nil
	}

	xmlBytes, err := encodeWindowsTaskXML(spec)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(spec.WorkDir, "meshagent-task-*.xml")
	if err != nil {
		return c.Errorf(c.CodeInternal, "create temp task xml: %v", err)
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()
	if _, err := tmp.Write(xmlBytes); err != nil {
		_ = tmp.Close()
		return c.Errorf(c.CodeInternal, "write temp task xml: %v", err)
	}
	if err := tmp.Close(); err != nil {
		return c.Errorf(c.CodeInternal, "close temp task xml: %v", err)
	}

	args := []string{"/Create", "/TN", spec.Name, "/XML", tmpPath, "/F"}
	if spec.RunAsUser != "" && spec.RunAsPassword != "" {
		args = append(args, "/RU", spec.RunAsUser, "/RP", spec.RunAsPassword)
	}
	if out, err := runner(ctx, "schtasks", args...); err != nil {
		msg := strings.TrimSpace(string(out))
		if strings.Contains(strings.ToLower(msg), "access is denied") {
			msg += " (hint: -trigger boot requires an Administrator terminal; use -trigger logon for current-user auto-start)"
		}
		return c.Errorf(c.CodeInternal, "schtasks create failed: %v (%s)", err, msg)
	}
	if startNow {
		if out, err := runner(ctx, "schtasks", "/Run", "/TN", spec.Name); err != nil {
			return c.Errorf(c.CodeInternal, "schtasks run failed: %v (%s)", err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

func runWindowsLifecycle(ctx context.Context, action string, spec serviceSpec, out io.Writer, runner cmdRunner) error {
	if _, qErr := runner(ctx, "schtasks", "/Query", "/TN", spec.Name); qErr == nil {
		return runWindowsSchtasksLifecycle(ctx, action, spec, out, runner)
	}
	return runWindowsRunKeyLifecycle(ctx, action, spec, out, runner)
}

func runWindowsSchtasksLifecycle(ctx context.Context, action string, spec serviceSpec, out io.Writer, runner cmdRunner) error {
	var args []string
	switch action {
	case "uninstall":
		_, _ = runner(ctx, "schtasks", "/End", "/TN", spec.Name) // best-effort stop before delete
		args = []string{"/Delete", "/TN", spec.Name, "/F"}
	case "start":
		args = []string{"/Run", "/TN", spec.Name}
	case "stop":
		args = []string{"/End", "/TN", spec.Name}
	case "status":
		args = []string{"/Query", "/TN", spec.Name, "/V", "/FO", "LIST"}
	}
	b, err := runner(ctx, "schtasks", args...)
	if err != nil {
		return c.Errorf(c.CodeInternal, "schtasks %s failed: %v (%s)", action, err, strings.TrimSpace(string(b)))
	}
	if len(b) > 0 {
		_, _ = out.Write(b)
	}
	return nil
}

func runWindowsRunKeyLifecycle(ctx context.Context, action string, spec serviceSpec, out io.Writer, runner cmdRunner) error {
	switch action {
	case "uninstall":
		_, _ = stopOtherWindowsAgentProcesses(ctx, runner) // best-effort stop before removing Run key
		b, err := runner(ctx, "reg", "delete", windowsRunRegKey, "/v", spec.Name, "/f")
		if err != nil {
			return c.Errorf(c.CodeInternal, "reg delete Run key failed: %v (%s)", err, strings.TrimSpace(string(b)))
		}
		fmt.Fprintf(out, "uninstalled %s\n", spec.Name)
		return nil
	case "stop":
		b, err := stopOtherWindowsAgentProcesses(ctx, runner)
		if err != nil {
			return c.Errorf(c.CodeInternal, "stop meshagent failed: %v (%s)", err, strings.TrimSpace(string(b)))
		}
		fmt.Fprintf(out, "stopped %s\n", spec.Name)
		return nil
	case "start":
		b, err := runner(ctx, "reg", "query", windowsRunRegKey, "/v", spec.Name)
		if err != nil {
			return c.Errorf(c.CodeNotFound, "service %q not installed in Run key: %v (%s)", spec.Name, err, strings.TrimSpace(string(b)))
		}
		cmdLine := extractRegSZValue(string(b))
		if cmdLine == "" {
			return c.Errorf(c.CodeInternal, "empty Run key command for %q", spec.Name)
		}
		_, _ = stopOtherWindowsAgentProcesses(ctx, runner) // best-effort cleanup of stale daemons
		var runOut []byte
		if script := extractWindowsStartScript(cmdLine); script != "" {
			runOut, err = runner(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-WindowStyle", "Hidden", "-Command", script)
		} else {
			runOut, err = runner(ctx, "cmd", "/C", cmdLine)
		}
		if err != nil {
			return c.Errorf(c.CodeInternal, "start %s failed: %v (%s)", spec.Name, err, strings.TrimSpace(string(runOut)))
		}
		fmt.Fprintf(out, "started %s\n", spec.Name)
		return nil
	case "status":
		b, err := runner(ctx, "reg", "query", windowsRunRegKey, "/v", spec.Name)
		if err != nil {
			return c.Errorf(c.CodeNotFound, "service %q not installed: %v (%s)", spec.Name, err, strings.TrimSpace(string(b)))
		}
		cntCmd := fmt.Sprintf("(Get-Process -Name meshagent -ErrorAction SilentlyContinue | Where-Object { $_.Id -ne %d } | Measure-Object).Count", os.Getpid())
		cntBytes, _ := runner(ctx, "powershell.exe", "-NoProfile", "-Command", cntCmd)
		cnt := strings.TrimSpace(string(cntBytes))
		if cnt == "" {
			cnt = "unknown"
		}
		fmt.Fprintf(out, "RunKey: %s\\%s\nRunningProcesses: %s\n%s\n", windowsRunRegKey, spec.Name, cnt, strings.TrimSpace(string(b)))
		return nil
	default:
		return c.Errorf(c.CodeInvalidArgument, "unknown action %q", action)
	}
}

func systemdUnitPath(spec serviceSpec, homeDir string) string {
	if spec.SystemScope {
		return filepath.Join("/etc/systemd/system", spec.Name+".service")
	}
	return filepath.Join(homeDir, ".config", "systemd", "user", spec.Name+".service")
}

func systemctlArgs(systemScope bool, args ...string) []string {
	if systemScope {
		return args
	}
	return append([]string{"--user"}, args...)
}

func installSystemdService(ctx context.Context, spec serviceSpec, homeDir string, startNow bool, runner cmdRunner) error {
	unitPath := systemdUnitPath(spec, homeDir)
	if err := os.MkdirAll(filepath.Dir(unitPath), 0o755); err != nil {
		return c.Errorf(c.CodeInternal, "create systemd unit dir: %v", err)
	}
	if err := os.WriteFile(unitPath, []byte(renderSystemdUnit(spec)), 0o644); err != nil {
		return c.Errorf(c.CodeInternal, "write systemd unit: %v", err)
	}
	if out, err := runner(ctx, "systemctl", systemctlArgs(spec.SystemScope, "daemon-reload")...); err != nil {
		return c.Errorf(c.CodeInternal, "systemctl daemon-reload: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	enArgs := []string{"enable"}
	if startNow {
		enArgs = append(enArgs, "--now")
	}
	enArgs = append(enArgs, spec.Name+".service")
	if out, err := runner(ctx, "systemctl", systemctlArgs(spec.SystemScope, enArgs...)...); err != nil {
		return c.Errorf(c.CodeInternal, "systemctl enable: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func runLinuxLifecycle(ctx context.Context, action string, spec serviceSpec, homeDir string, out io.Writer, runner cmdRunner) error {
	unit := spec.Name + ".service"
	if action == "uninstall" {
		_, _ = runner(ctx, "systemctl", systemctlArgs(spec.SystemScope, "disable", "--now", unit)...) // best-effort
		if err := os.Remove(systemdUnitPath(spec, homeDir)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return c.Errorf(c.CodeInternal, "remove systemd unit: %v", err)
		}
		_, _ = runner(ctx, "systemctl", systemctlArgs(spec.SystemScope, "daemon-reload")...) // best-effort
		fmt.Fprintf(out, "uninstalled %s\n", unit)
		return nil
	}
	b, err := runner(ctx, "systemctl", systemctlArgs(spec.SystemScope, action, unit)...)
	if err != nil {
		return c.Errorf(c.CodeInternal, "systemctl %s failed: %v (%s)", action, err, strings.TrimSpace(string(b)))
	}
	if len(b) > 0 {
		_, _ = out.Write(b)
	}
	return nil
}

func launchdPlistPath(spec serviceSpec, homeDir string) string {
	return filepath.Join(homeDir, "Library", "LaunchAgents", spec.Name+".plist")
}

func installLaunchdService(ctx context.Context, spec serviceSpec, homeDir string, runner cmdRunner) error {
	plistPath := launchdPlistPath(spec, homeDir)
	if err := os.MkdirAll(filepath.Dir(plistPath), 0o755); err != nil {
		return c.Errorf(c.CodeInternal, "create LaunchAgents dir: %v", err)
	}
	body, err := renderLaunchdPlist(spec)
	if err != nil {
		return err
	}
	if err := os.WriteFile(plistPath, []byte(body), 0o644); err != nil {
		return c.Errorf(c.CodeInternal, "write launchd plist: %v", err)
	}
	_, _ = runner(ctx, "launchctl", "unload", plistPath) // ignore if not loaded yet
	if out, err := runner(ctx, "launchctl", "load", "-w", plistPath); err != nil {
		return c.Errorf(c.CodeInternal, "launchctl load failed: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func runDarwinLifecycle(ctx context.Context, action string, spec serviceSpec, homeDir string, out io.Writer, runner cmdRunner) error {
	plistPath := launchdPlistPath(spec, homeDir)
	switch action {
	case "uninstall":
		_, _ = runner(ctx, "launchctl", "unload", "-w", plistPath) // best-effort
		if err := os.Remove(plistPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return c.Errorf(c.CodeInternal, "remove launchd plist: %v", err)
		}
		fmt.Fprintf(out, "uninstalled %s\n", spec.Name)
		return nil
	case "start":
		_, err := runner(ctx, "launchctl", "start", spec.Name)
		return err
	case "stop":
		_, err := runner(ctx, "launchctl", "stop", spec.Name)
		return err
	case "status":
		b, err := runner(ctx, "launchctl", "list", spec.Name)
		if err != nil {
			return c.Errorf(c.CodeInternal, "launchctl list failed: %v (%s)", err, strings.TrimSpace(string(b)))
		}
		_, _ = out.Write(b)
		return nil
	}
	return nil
}

func xmlEscape(s string) (string, error) {
	var buf bytes.Buffer
	if err := xml.EscapeText(&buf, []byte(s)); err != nil {
		return "", c.Errorf(c.CodeInternal, "xml escape: %v", err)
	}
	return buf.String(), nil
}

func renderWindowsTaskXML(spec serviceSpec) (string, error) {
	cmd, err := xmlEscape(spec.BinaryPath)
	if err != nil {
		return "", err
	}
	cfgArg, err := xmlEscape(fmt.Sprintf(`watchdog -config "%s"`, spec.ConfigPath))
	if err != nil {
		return "", err
	}
	workDir, err := xmlEscape(spec.WorkDir)
	if err != nil {
		return "", err
	}
	triggerXML := `<BootTrigger><Enabled>true</Enabled><Delay>PT15S</Delay></BootTrigger>`
	logonType := "S4U"
	if spec.RunAsPassword != "" {
		logonType = "Password"
	}
	if spec.Trigger == "logon" {
		triggerXML = `<LogonTrigger><Enabled>true</Enabled></LogonTrigger>`
		logonType = "InteractiveToken"
	}
	userXML := ""
	if spec.RunAsUser != "" {
		u, err := xmlEscape(spec.RunAsUser)
		if err != nil {
			return "", err
		}
		userXML = "<UserId>" + u + "</UserId>"
	}
	return fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo><Description>Machine Mesh Agent</Description></RegistrationInfo>
  <Triggers>%s</Triggers>
  <Principals>
    <Principal id="Author">%s<LogonType>%s</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <StartWhenAvailable>true</StartWhenAvailable>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <Hidden>true</Hidden>
    <RestartOnFailure><Interval>PT1M</Interval><Count>999</Count></RestartOnFailure>
  </Settings>
  <Actions Context="Author">
    <Exec><Command>%s</Command><Arguments>%s</Arguments><WorkingDirectory>%s</WorkingDirectory></Exec>
  </Actions>
</Task>
`, triggerXML, userXML, logonType, cmd, cfgArg, workDir), nil
}

func encodeWindowsTaskXML(spec serviceSpec) ([]byte, error) {
	body, err := renderWindowsTaskXML(spec)
	if err != nil {
		return nil, err
	}
	body = strings.Replace(body, `encoding="UTF-8"`, `encoding="UTF-16"`, 1)
	return encodeUTF16LEBOM(body), nil
}

func encodeUTF16LEBOM(s string) []byte {
	words := utf16.Encode([]rune(s))
	out := make([]byte, 2+len(words)*2)
	out[0], out[1] = 0xFF, 0xFE
	for i, w := range words {
		out[2+i*2] = byte(w)
		out[2+i*2+1] = byte(w >> 8)
	}
	return out
}

func renderSystemdUnit(spec serviceSpec) string {
	var b strings.Builder
	b.WriteString("[Unit]\nDescription=Machine Mesh Agent\nAfter=network-online.target\nWants=network-online.target\n\n[Service]\nType=simple\n")
	if spec.SystemScope && spec.RunAsUser != "" {
		fmt.Fprintf(&b, "User=%s\n", spec.RunAsUser)
	}
	fmt.Fprintf(&b, "WorkingDirectory=%s\nExecStart=%q -config %q\nRestart=always\nRestartSec=5\nStartLimitIntervalSec=0\n",
		spec.WorkDir, spec.BinaryPath, spec.ConfigPath)
	wanted := "default.target"
	if spec.SystemScope {
		wanted = "multi-user.target"
	}
	fmt.Fprintf(&b, "\n[Install]\nWantedBy=%s\n", wanted)
	return b.String()
}

func renderLaunchdPlist(spec serviceSpec) (string, error) {
	label, err := xmlEscape(spec.Name)
	if err != nil {
		return "", err
	}
	bin, err := xmlEscape(spec.BinaryPath)
	if err != nil {
		return "", err
	}
	cfg, err := xmlEscape(spec.ConfigPath)
	if err != nil {
		return "", err
	}
	wd, err := xmlEscape(spec.WorkDir)
	if err != nil {
		return "", err
	}
	logPath, err := xmlEscape(spec.LogFile)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>%s</string>
  <key>ProgramArguments</key>
  <array>
    <string>%s</string>
    <string>-config</string>
    <string>%s</string>
  </array>
  <key>WorkingDirectory</key><string>%s</string>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>%s</string>
  <key>StandardErrorPath</key><string>%s</string>
</dict>
</plist>
`, label, bin, cfg, wd, logPath, logPath), nil
}
