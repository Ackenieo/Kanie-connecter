package broker

import (
	"context"

	c "github.com/machine-mesh/mesh/contracts"
)

// callerCtx is whom a control-channel request acts for (docs/rfc/0001).
type callerCtx struct {
	user   c.User
	caller c.Machine
	task   *c.Task // nil for OriginLocal
	role   c.CallerRole
}

// resolveCaller maps a request origin to its acting human. OriginTask needs
// a live lease when checkLease is set; OriginLocal acts as the machine owner
// and must not carry task fields, so a local session can never borrow a
// task's (possibly different) creator identity.
func (r *Router) resolveCaller(ctx context.Context, callerID c.MachineID, origin c.CallOrigin, taskID c.TaskID, epoch int64, checkLease bool, declaredRole c.CallerRole) (callerCtx, error) {
	switch origin {
	case c.OriginLocal:
		return r.resolveLocalCaller(ctx, callerID, taskID, epoch, declaredRole)
	case "", c.OriginTask:
	default:
		return callerCtx{}, c.Errorf(c.CodeInvalidArgument, "unknown origin %q", origin)
	}
	task, err := r.deps.Tasks.Get(ctx, taskID)
	if err != nil {
		return callerCtx{}, toContractError(err)
	}
	if checkLease && !r.holdsValidLease(task, callerID, epoch) {
		return callerCtx{}, c.Errorf(c.CodeLeaseLost, "caller %s epoch %d does not hold task %s", callerID, epoch, taskID)
	}
	user, err := r.deps.Dir.User(ctx, task.CreatedBy)
	if err != nil {
		return callerCtx{}, toContractError(err)
	}
	caller, err := r.deps.Dir.Machine(ctx, callerID)
	if err != nil {
		return callerCtx{}, toContractError(err)
	}
	role := c.ResolveCallerRole(c.OriginTask, &task, declaredRole)
	return callerCtx{user: user, caller: caller, task: &task, role: role}, nil
}

func (r *Router) resolveLocalCaller(ctx context.Context, callerID c.MachineID, taskID c.TaskID, epoch int64, declaredRole c.CallerRole) (callerCtx, error) {
	if taskID != "" || epoch != 0 {
		return callerCtx{}, c.Errorf(c.CodeInvalidArgument, "local origin must not carry task/epoch")
	}
	caller, err := r.deps.Dir.Machine(ctx, callerID)
	if err != nil {
		return callerCtx{}, toContractError(err)
	}
	user, err := r.deps.Dir.User(ctx, caller.Owner)
	if err != nil {
		return callerCtx{}, toContractError(err)
	}
	if user.Disabled {
		return callerCtx{}, c.Errorf(c.CodeDenied, "owner of machine %s is disabled", callerID)
	}
	role := c.ResolveCallerRole(c.OriginLocal, nil, declaredRole)
	return callerCtx{user: user, caller: caller, role: role}, nil
}
