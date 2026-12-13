package imgw

import (
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// Only the active reply address is durable. Never write message bodies or grants.
func (g *Gateway) saveRoute(id c.TaskID, ref c.IMMessageRef) error {
	dir := g.cfg.RouteDir
	if dir == "" || !id.Valid() {
		return nil
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".route-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(ref)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), filepath.Join(dir, string(id)+".json"))
}

func (g *Gateway) restoreRoutes() {
	dir := g.cfg.RouteDir
	if dir == "" {
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		log.Printf("imgw: cannot read task routes: %v", err)
	}
	for _, e := range entries {
		id := c.TaskID(strings.TrimSuffix(e.Name(), ".json"))
		if !id.Valid() || !strings.HasSuffix(e.Name(), ".json") || !e.Type().IsRegular() {
			continue
		}
		info, err := e.Info()
		if err != nil || info.Size() > 8192 {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
		var ref c.IMMessageRef
		if err != nil || json.Unmarshal(raw, &ref) != nil || ref.Chat.Platform == "" || ref.Chat.ChatID == "" || ref.MessageID == "" {
			continue
		}
		g.progress[id] = &taskProgress{ref: ref, submitted: true}
	}
}

func (g *Gateway) forgetRoute(id c.TaskID) {
	if g.cfg.RouteDir != "" && id.Valid() {
		if err := os.Remove(filepath.Join(g.cfg.RouteDir, string(id)+".json")); err != nil && !os.IsNotExist(err) {
			log.Printf("imgw: delete route %s: %v", id, err)
		}
	}
}

// The separator is internal; only the platform room ID goes on the wire.
func roomID(id string) string  { room, _, _ := strings.Cut(id, "\x1f"); return room }
func topicID(id string) string { _, thread, _ := strings.Cut(id, "\x1f"); return thread }

func (g *Gateway) taskChat(task c.Task) (c.IMChat, bool) {
	g.mu.Lock()
	if p := g.progress[task.ID]; p != nil {
		chat := p.ref.Chat
		g.mu.Unlock()
		return chat, true
	}
	g.mu.Unlock()
	// A user's latest conversation is not a reliable address for another task.
	if _, multi := g.deps.IM.(*MultiIM); multi {
		return c.IMChat{}, false
	}
	return g.lookupChat(task.CreatedBy)
}
