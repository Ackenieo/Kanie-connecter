package fakes_test

import (
	"testing"

	"github.com/machine-mesh/mesh/contracts/contracttest"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestFakesPassConformance(t *testing.T) {
	t.Run("Directory", func(t *testing.T) {
		contracttest.RunDirectory(t, fakes.NewDirectory())
	})

	t.Run("TaskService", func(t *testing.T) {
		contracttest.RunTaskService(t, func(t *testing.T) contracttest.TaskEnv {
			clk := fakes.NewClock()
			dir := fakes.NewDirectory()
			return contracttest.TaskEnv{
				Tasks:   fakes.NewTasks(clk, dir),
				Dir:     dir,
				Advance: clk.Advance,
			}
		})
	})

	t.Run("Workspace", func(t *testing.T) {
		contracttest.RunWorkspace(t, func(t *testing.T) contracttest.WorkspaceMutator {
			ws := fakes.NewWorkspace(fakes.NewClock())
			return contracttest.WorkspaceMutator{
				WS:    ws,
				Write: ws.WriteFile,
				Read:  ws.ReadFile,
			}
		})
	})

	t.Run("Memory", func(t *testing.T) {
		contracttest.RunMemory(t, fakes.NewMemory(fakes.NewClock()))
	})
}
