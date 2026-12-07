package main

import (
	"context"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// notifyingTaskService announces tasks submitted through the IM gateway.
type notifyingTaskService struct {
	c.TaskService
	notify func(context.Context, c.Task)
}

func (s notifyingTaskService) Submit(ctx context.Context, req c.SubmitRequest) (c.Task, error) {
	task, err := s.TaskService.Submit(ctx, req)
	if err == nil {
		s.notify(ctx, task)
	}
	return task, err
}
