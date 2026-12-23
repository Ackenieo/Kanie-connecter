package daemon

import (
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

const (
	defaultReconnectLogInterval = 30 * time.Second
	maxConnErrLogBytes          = 240
)

var secretLogPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)(bearer\s+)\S+`),
	regexp.MustCompile(`(?i)((?:token|secret|key|password)=)[^\s&;]+`),
	regexp.MustCompile(`(?i)(authorization:\s*)\S+(?:\s+\S+)?`),
}

type reconnectLogger struct {
	mu         sync.Mutex
	interval   time.Duration
	lastErr    string
	lastLog    time.Time
	suppressed int
	downSince  time.Time
	everConn   bool
}

func newReconnectLogger(interval time.Duration) *reconnectLogger {
	if interval <= 0 {
		interval = defaultReconnectLogInterval
	}
	return &reconnectLogger{interval: interval}
}

func (r *reconnectLogger) shouldLogErr(now time.Time, errMsg string) (bool, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.downSince.IsZero() {
		r.downSince = now
	}
	if !r.lastLog.IsZero() && errMsg == r.lastErr && now.Sub(r.lastLog) < r.interval {
		r.suppressed++
		return false, 0
	}
	sup := r.suppressed
	r.suppressed = 0
	r.lastErr = errMsg
	r.lastLog = now
	return true, sup
}

func (r *reconnectLogger) onConnected(now time.Time) (reconnected bool, downtime time.Duration, suppressed int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	reconnected = r.everConn || !r.downSince.IsZero()
	if !r.downSince.IsZero() {
		downtime = now.Sub(r.downSince).Round(time.Millisecond)
		if downtime < 0 {
			downtime = 0
		}
	}
	suppressed = r.suppressed
	r.everConn = true
	r.downSince = time.Time{}
	r.lastErr = ""
	r.lastLog = time.Time{}
	r.suppressed = 0
	return reconnected, downtime, suppressed
}

func (d *Daemon) logger() *slog.Logger {
	if d.cfg.Logger != nil {
		return d.cfg.Logger
	}
	return slog.Default()
}

func (d *Daemon) machineLogID() string {
	d.mu.Lock()
	mid := d.machineID
	if mid == "" {
		mid = d.cfg.MachineID
	}
	d.mu.Unlock()
	return string(mid)
}

func sanitizeConnErr(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	s = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(s)
	for _, re := range secretLogPatterns {
		s = re.ReplaceAllString(s, "${1}[redacted]")
	}
	s = strings.TrimSpace(s)
	if len(s) > maxConnErrLogBytes {
		return s[:maxConnErrLogBytes] + "..."
	}
	return s
}

func (d *Daemon) logDialFailure(err error, httpStatus int, needBootAuth bool, nextWait time.Duration) {
	msg := sanitizeConnErr(err)
	if httpStatus > 0 && !strings.Contains(msg, fmt.Sprintf("http %d", httpStatus)) {
		msg = fmt.Sprintf("http %d: %s", httpStatus, msg)
	}
	now := d.clock.Now()
	ok, sup := d.connLog.shouldLogErr(now, "dial:"+msg)
	if !ok {
		return
	}
	attrs := []any{
		"machine_id", d.machineLogID(),
		"backoff", nextWait.Round(time.Millisecond).String(),
		"boot_auth", needBootAuth,
		"err", msg,
	}
	if httpStatus > 0 {
		attrs = append(attrs, "http_status", httpStatus)
	}
	if sup > 0 {
		attrs = append(attrs, "suppressed", sup)
	}
	d.logger().Warn("cloud dial failed", attrs...)
}

func (d *Daemon) logDisconnect(connectedAt time.Time, err error, nextWait time.Duration) {
	msg := sanitizeConnErr(err)
	now := d.clock.Now()
	ok, sup := d.connLog.shouldLogErr(now, "conn:"+msg)
	if !ok {
		return
	}
	sessionDur := now.Sub(connectedAt).Round(time.Millisecond)
	if sessionDur < 0 {
		sessionDur = 0
	}
	attrs := []any{
		"machine_id", d.machineLogID(),
		"session_dur", sessionDur.String(),
		"backoff", nextWait.Round(time.Millisecond).String(),
		"err", msg,
	}
	if sup > 0 {
		attrs = append(attrs, "suppressed", sup)
	}
	d.logger().Warn("cloud disconnected", attrs...)
}

func (d *Daemon) logWelcomeConnected(w c.Welcome) {
	reconn, downtime, sup := d.connLog.onConnected(d.clock.Now())
	mid := string(w.Machine)
	if mid == "" {
		mid = d.machineLogID()
	}
	attrs := []any{
		"machine_id", mid,
		"user_id", string(w.Owner),
		"session", w.Session,
		"peer_policies", len(w.PeerPolicies),
	}
	if reconn && downtime > 0 {
		attrs = append(attrs, "downtime", downtime.String())
	}
	if sup > 0 {
		attrs = append(attrs, "suppressed", sup)
	}
	if reconn {
		d.logger().Info("cloud reconnected", attrs...)
		return
	}
	d.logger().Info("cloud connected", attrs...)
}

func (d *Daemon) logKilled() {
	d.logger().Warn("machine killed by cloud", "machine_id", d.machineLogID())
}

func (d *Daemon) logBootKeySaveErr(keyID string, err error) {
	d.logger().Warn("boot key save failed",
		"machine_id", d.machineLogID(),
		"key_id", keyID,
		"err", sanitizeConnErr(err),
	)
}

func (d *Daemon) logPeerPolicyAck(ack c.PeerPolicyAck) {
	if ack.Accepted {
		return
	}
	var code string
	var msg string
	if ack.Error != nil {
		code = string(ack.Error.Code)
		msg = sanitizeConnErr(ack.Error)
	}
	d.logger().Warn("peer policy rejected by cloud",
		"machine_id", string(ack.Machine),
		"revision", ack.Revision,
		"code", code,
		"err", msg,
	)
}

func (d *Daemon) logPeerPolicyPublishErr(rev uint64, err error) {
	d.logger().Warn("peer policy publish failed",
		"machine_id", d.machineLogID(),
		"revision", rev,
		"err", sanitizeConnErr(err),
	)
}

func (d *Daemon) logPeerPolicyTampered(err error) {
	d.logger().Error("local peer_policy.json tampered; failing closed",
		"machine_id", d.machineLogID(),
		"err", sanitizeConnErr(err),
	)
}

func (d *Daemon) logPeerPolicyEnsureErr(err error) {
	d.logger().Error("ensure local peer policy failed",
		"machine_id", d.machineLogID(),
		"err", sanitizeConnErr(err),
	)
}
