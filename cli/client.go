package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

// Client calls meshd's HTTP REST API (contracts/httpapi.go).
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

// NewClient constructs a REST client for meshd.
func NewClient(baseURL, token string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		http:    httpClient,
	}
}

func (cl *Client) doJSON(ctx context.Context, method, path string, reqBody, respBody any) error {
	var body io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return c.Errorf(c.CodeInvalidArgument, "marshal request: %v", err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, cl.baseURL+path, body)
	if err != nil {
		return c.Errorf(c.CodeInvalidArgument, "build request: %v", err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if cl.token != "" {
		req.Header.Set("Authorization", "Bearer "+cl.token)
	}

	resp, err := cl.http.Do(req)
	if err != nil {
		return c.Errorf(c.CodeUnavailable, "http %s %s: %v", method, path, err)
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return c.Errorf(c.CodeUnavailable, "read response: %v", err)
	}
	if resp.StatusCode >= http.StatusBadRequest {
		var wireErr c.Error
		if json.Unmarshal(rawResp, &wireErr) == nil && wireErr.Code != "" {
			return &wireErr
		}
		msg := strings.TrimSpace(string(rawResp))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		if msg == "" {
			msg = resp.Status
		}
		return c.Errorf(c.CodeFromHTTP(resp.StatusCode), "%s", msg)
	}
	if respBody != nil && len(bytes.TrimSpace(rawResp)) > 0 {
		if err := json.Unmarshal(rawResp, respBody); err != nil {
			return c.Errorf(c.CodeInternal, "decode response: %v", err)
		}
	}
	return nil
}

func (cl *Client) CreateUser(ctx context.Context, req c.CreateUserRequest) (c.User, error) {
	var out c.User
	err := cl.doJSON(ctx, http.MethodPost, c.RouteAdminUsers, req, &out)
	return out, err
}

func (cl *Client) CreateBindCode(ctx context.Context, userID c.UserID) (c.BindCodeResponse, error) {
	var out c.BindCodeResponse
	path := fmt.Sprintf("/v1/admin/users/%s/bind-code", url.PathEscape(string(userID)))
	err := cl.doJSON(ctx, http.MethodPost, path, nil, &out)
	return out, err
}

func (cl *Client) ListBootKeyRecipients(ctx context.Context) (c.ListBootKeyRecipientsResponse, error) {
	var out c.ListBootKeyRecipientsResponse
	err := cl.doJSON(ctx, http.MethodGet, c.RouteAdminBootKeyRecipients, nil, &out)
	return out, err
}

func (cl *Client) SetUserBootKeyPolicy(ctx context.Context, userID c.UserID, policy c.BootKeyPolicy) (c.OKResponse, error) {
	var out c.OKResponse
	path := fmt.Sprintf("/v1/admin/users/%s/boot-key", url.PathEscape(string(userID)))
	err := cl.doJSON(ctx, http.MethodPost, path, c.SetBootKeyPolicyRequest{Policy: policy}, &out)
	return out, err
}

func (cl *Client) BroadcastBootKey(ctx context.Context) (c.BroadcastBootKeyResponse, error) {
	var out c.BroadcastBootKeyResponse
	err := cl.doJSON(ctx, http.MethodPost, c.RouteAdminBootKeyBroadcast, nil, &out)
	return out, err
}

func (cl *Client) RegisterMachine(ctx context.Context, req c.RegisterMachineRequest) (c.RegisterMachineResponse, error) {
	var out c.RegisterMachineResponse
	err := cl.doJSON(ctx, http.MethodPost, c.RouteAdminMachines, req, &out)
	return out, err
}

func (cl *Client) ListMachines(ctx context.Context) (c.ListMachinesResponse, error) {
	var out c.ListMachinesResponse
	err := cl.doJSON(ctx, http.MethodGet, c.RouteAdminMachines, nil, &out)
	return out, err
}

func (cl *Client) UpdateMachinePolicy(ctx context.Context, machineID c.MachineID, req c.UpdateMachinePolicyRequest) (c.Machine, error) {
	var out c.Machine
	path := fmt.Sprintf("/v1/admin/machines/%s/policy", url.PathEscape(string(machineID)))
	err := cl.doJSON(ctx, http.MethodPost, path, req, &out)
	return out, err
}

func (cl *Client) ListPeerRules(ctx context.Context) (c.ListPeerRulesResponse, error) {
	var out c.ListPeerRulesResponse
	err := cl.doJSON(ctx, http.MethodGet, c.RouteAdminPeerRules, nil, &out)
	return out, err
}

func (cl *Client) GrantPeer(ctx context.Context, rule c.PeerRule) (c.OKResponse, error) {
	var out c.OKResponse
	err := cl.doJSON(ctx, http.MethodPost, c.RouteAdminPeerRules, rule, &out)
	return out, err
}

func (cl *Client) RevokeMachine(ctx context.Context, machineID c.MachineID) (c.OKResponse, error) {
	var out c.OKResponse
	path := fmt.Sprintf("/v1/admin/machines/%s/revoke", url.PathEscape(string(machineID)))
	err := cl.doJSON(ctx, http.MethodPost, path, nil, &out)
	return out, err
}

func (cl *Client) SubmitTask(ctx context.Context, req c.SubmitRequest) (c.Task, error) {
	var out c.Task
	err := cl.doJSON(ctx, http.MethodPost, c.RouteTasks, req, &out)
	return out, err
}

func (cl *Client) IsUserToken() bool {
	return strings.HasPrefix(cl.token, "ut_")
}

func (cl *Client) TaskStatus(ctx context.Context, taskID c.TaskID, cursor, waitS int) (c.TaskStatusResponse, error) {
	var out c.TaskStatusResponse
	err := cl.doJSON(ctx, http.MethodGet, taskStatusPath("/v1/tasks/", taskID, cursor, waitS), nil, &out)
	return out, err
}

func taskStatusPath(prefix string, taskID c.TaskID, cursor, waitS int) string {
	q := url.Values{}
	if cursor > 0 {
		q.Set("cursor", strconv.Itoa(cursor))
	}
	if waitS > 0 {
		q.Set("wait_s", strconv.Itoa(waitS))
	}
	path := prefix + url.PathEscape(string(taskID))
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return path
}

func (cl *Client) CancelTask(ctx context.Context, taskID c.TaskID, by c.UserID) (c.OKResponse, error) {
	var out c.OKResponse
	path := fmt.Sprintf("/v1/tasks/%s/cancel", url.PathEscape(string(taskID)))
	err := cl.doJSON(ctx, http.MethodPost, path, c.CancelTaskRequest{By: by}, &out)
	return out, err
}

func (cl *Client) TagMilestone(ctx context.Context, projectID c.ProjectID, req c.MilestoneArgs) (c.OKResponse, error) {
	var out c.OKResponse
	path := fmt.Sprintf("/v1/projects/%s/milestones", url.PathEscape(string(projectID)))
	err := cl.doJSON(ctx, http.MethodPost, path, req, &out)
	return out, err
}

func (cl *Client) Promote(ctx context.Context, projectID c.ProjectID, req c.PromoteRequest) (c.OKResponse, error) {
	var out c.OKResponse
	path := fmt.Sprintf("/v1/projects/%s/promote", url.PathEscape(string(projectID)))
	err := cl.doJSON(ctx, http.MethodPost, path, req, &out)
	return out, err
}

func (cl *Client) CreateUserToken(ctx context.Context, userID c.UserID, name string) (c.CreateUserTokenResponse, error) {
	var out c.CreateUserTokenResponse
	path := fmt.Sprintf("/v1/admin/users/%s/tokens", url.PathEscape(string(userID)))
	err := cl.doJSON(ctx, http.MethodPost, path, c.CreateUserTokenRequest{Name: name}, &out)
	return out, err
}

func (cl *Client) ListUserTokens(ctx context.Context, userID c.UserID) (c.ListUserTokensResponse, error) {
	var out c.ListUserTokensResponse
	path := fmt.Sprintf("/v1/admin/users/%s/tokens", url.PathEscape(string(userID)))
	err := cl.doJSON(ctx, http.MethodGet, path, nil, &out)
	return out, err
}

func (cl *Client) RevokeUserToken(ctx context.Context, tokenID string) (c.OKResponse, error) {
	var out c.OKResponse
	path := fmt.Sprintf("/v1/admin/user-tokens/%s/revoke", url.PathEscape(tokenID))
	err := cl.doJSON(ctx, http.MethodPost, path, nil, &out)
	return out, err
}

func (cl *Client) UserMe(ctx context.Context) (c.User, error) {
	var out c.User
	err := cl.doJSON(ctx, http.MethodGet, c.RouteUserMe, nil, &out)
	return out, err
}

func (cl *Client) UserMachines(ctx context.Context) (c.ListMachinesResponse, error) {
	var out c.ListMachinesResponse
	err := cl.doJSON(ctx, http.MethodGet, c.RouteUserMachines, nil, &out)
	return out, err
}

func (cl *Client) UserSubmitTask(ctx context.Context, req c.SubmitRequest) (c.Task, error) {
	var out c.Task
	err := cl.doJSON(ctx, http.MethodPost, c.RouteUserTasks, req, &out)
	return out, err
}

func (cl *Client) UserTaskStatus(ctx context.Context, taskID c.TaskID, cursor, waitS int) (c.TaskStatusResponse, error) {
	var out c.TaskStatusResponse
	err := cl.doJSON(ctx, http.MethodGet, taskStatusPath("/v1/user/tasks/", taskID, cursor, waitS), nil, &out)
	return out, err
}

func (cl *Client) UserCancelTask(ctx context.Context, taskID c.TaskID) (c.OKResponse, error) {
	var out c.OKResponse
	path := fmt.Sprintf("/v1/user/tasks/%s/cancel", url.PathEscape(string(taskID)))
	err := cl.doJSON(ctx, http.MethodPost, path, nil, &out)
	return out, err
}
