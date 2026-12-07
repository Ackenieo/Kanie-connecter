package fakes

import (
	"context"
	"slices"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func (d *Directory) RenameMachine(_ context.Context, id c.MachineID, name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return c.Errorf(c.CodeInvalidArgument, "machine name required")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	machine, ok := d.machines[id]
	if !ok {
		return c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	machine.Name = name
	d.machines[id] = machine
	return nil
}

func (d *Directory) UpdateMachineMetadata(_ context.Context, id c.MachineID, capabilities, tools []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	machine, ok := d.machines[id]
	if !ok {
		return c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	if capabilities != nil {
		machine.Capabilities = slices.Clone(capabilities)
	}
	if tools != nil {
		machine.Tools = slices.Clone(tools)
	}
	d.machines[id] = machine
	return nil
}
