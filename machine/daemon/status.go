package daemon

import "time"

// ConnectionState describes the control channel independently of the UI.
type ConnectionState string

const (
	Connecting   ConnectionState = "connecting"
	Online       ConnectionState = "online"
	Stale        ConnectionState = "stale"
	Reconnecting ConnectionState = "reconnecting"
)

// ConnectionStatus is a credential-free snapshot. LastReply is local receipt
// time of the latest Welcome or HeartbeatAck, including across reconnects.
type ConnectionStatus struct {
	State             ConnectionState
	LastReply         time.Time
	HeartbeatInterval time.Duration
}

// ConnectionStatus reads local state without sending traffic or changing leases.
func (d *Daemon) ConnectionStatus() ConnectionStatus {
	d.mu.Lock()
	status := d.status
	d.mu.Unlock()
	if status.State == Online && d.clock.Now().Sub(status.LastReply) >= 3*status.HeartbeatInterval {
		status.State = Stale
	}
	return status
}

func (d *Daemon) recordReply(sess *wsSession, welcomeInterval time.Duration) {
	now := d.clock.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.conn != sess {
		return
	}
	if welcomeInterval > 0 {
		d.status.State = Online
		d.status.HeartbeatInterval = welcomeInterval
	}
	if d.status.State == Online {
		d.status.LastReply = now
	}
}
