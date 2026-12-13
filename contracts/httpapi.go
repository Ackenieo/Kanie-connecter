package contracts

import "net/http"

// HTTP REST routes for meshctl <-> meshd administration and task operations.
const (
	RouteHealthz                = "/healthz"
	RouteMachineChallenge       = "/v1/machine/challenge"
	RouteMachineSelfRegister    = "/v1/machine/register"
	RouteAdminBootKey           = "/v1/admin/boot-key"
	RouteAdminBootKeyRecipients = "/v1/admin/boot-key/recipients"
	RouteAdminBootKeyBroadcast  = "/v1/admin/boot-key/broadcast"
	RouteAdminUsers             = "/v1/admin/users"
	RouteAdminUserBindCode      = "/v1/admin/users/{id}/bind-code"
	RouteAdminUserBootKey       = "/v1/admin/users/{id}/boot-key"
	RouteAdminUserTokens        = "/v1/admin/users/{id}/tokens"
	RouteAdminUserTokenRevoke   = "/v1/admin/user-tokens/{id}/revoke"
	RouteAdminMachines          = "/v1/admin/machines"
	RouteAdminMachinePolicy     = "/v1/admin/machines/{id}/policy"
	RouteAdminMachineRev        = "/v1/admin/machines/{id}/revoke"
	RouteAdminPeerRules         = "/v1/admin/peer-rules"
	RouteUserMe                 = "/v1/user/me"
	RouteUserMachines           = "/v1/user/machines"
	RouteUserTasks              = "/v1/user/tasks"
	RouteUserTaskByID           = "/v1/user/tasks/{id}"
	RouteUserTaskCancel         = "/v1/user/tasks/{id}/cancel"
	RouteConsoleAttach          = "/v1/console/attach"
	RouteXferCreate             = "/v1/xfer"
	RouteXferItem               = "/v1/xfer/{id}"
	RouteXferDeliver            = "/v1/xfer/{id}/deliver"
	RouteXferFetch              = "/v1/xfer/{id}/fetch"
	RouteTasks                  = "/v1/tasks"
	RouteTaskByID               = "/v1/tasks/{id}"
	RouteTaskCancel             = "/v1/tasks/{id}/cancel"
	RouteProjectMilestones      = "/v1/projects/{id}/milestones"
	RouteProjectPromote         = "/v1/projects/{id}/promote"
)

// CreateUserRequest creates a new team member.
type CreateUserRequest struct {
	Name string `json:"name"`
	Role Role   `json:"role"`
}

// CreateUserTokenRequest issues a user-scoped bearer token (ut_...).
type CreateUserTokenRequest struct {
	Name string `json:"name"`
}

// CreateUserTokenResponse returns the created token metadata and one-time raw secret.
type CreateUserTokenResponse struct {
	Token    UserTokenInfo `json:"token"`
	RawToken string        `json:"raw_token"`
}

// ListUserTokensResponse lists user-scoped API tokens.
type ListUserTokensResponse struct {
	Tokens []UserTokenInfo `json:"tokens"`
}

// BindCodeResponse returns a single-use IM binding code.
type BindCodeResponse struct {
	Code      string `json:"code"`
	ExpiresAt string `json:"expires_at,omitempty"`
}

// SetBootKeyPolicyRequest updates whether a user receives startup key files via IM.
type SetBootKeyPolicyRequest struct {
	Policy BootKeyPolicy `json:"policy"`
}

// ListBootKeyRecipientsResponse lists users and their boot-key IM eligibility.
type ListBootKeyRecipientsResponse struct {
	Recipients []BootKeyRecipient `json:"recipients"`
}

// BroadcastBootKeyResponse reports the result of an on-demand IM key broadcast.
type BroadcastBootKeyResponse struct {
	KeyID string `json:"key_id"`
	Sent  int    `json:"sent"`
}

// RegisterMachineRequest registers a machine and optionally sets sharing/caps/isolation.
type RegisterMachineRequest struct {
	Name            string      `json:"name"`
	Owner           UserID      `json:"owner"`
	Shared          bool        `json:"shared,omitempty"`
	Dispatchers     []UserID    `json:"dispatchers,omitempty"`
	Capabilities    []string    `json:"capabilities,omitempty"`
	AllowedProjects []ProjectID `json:"allowed_projects,omitempty"`
	DeniedTools     []string    `json:"denied_tools,omitempty"`
}

// SelfRegisterMachineRequest registers a machine on startup after proving
// possession of the server's current startup key file.
type SelfRegisterMachineRequest struct {
	Name               string      `json:"name"`
	Owner              UserID      `json:"owner,omitempty"`
	Shared             bool        `json:"shared,omitempty"`
	Capabilities       []string    `json:"capabilities,omitempty"`
	AllowedProjects    []ProjectID `json:"allowed_projects,omitempty"`
	DeniedTools        []string    `json:"denied_tools,omitempty"`
	ChallengeID        string      `json:"challenge_id,omitempty"`
	ChallengePlaintext string      `json:"challenge_plaintext,omitempty"`
}

// UpdateMachinePolicyRequest updates ownership, sharing, project scoping, or tool denials.
// Nil fields are left unchanged; empty slice pointers clear existing lists.
type UpdateMachinePolicyRequest struct {
	Owner           *UserID      `json:"owner,omitempty"`
	Shared          *bool        `json:"shared,omitempty"`
	Dispatchers     *[]UserID    `json:"dispatchers,omitempty"`
	AllowedProjects *[]ProjectID `json:"allowed_projects,omitempty"`
	DeniedTools     *[]string    `json:"denied_tools,omitempty"`
}

// ListPeerRulesResponse lists configured cross-machine peer ACL rules.
type ListPeerRulesResponse struct {
	Rules []PeerRule `json:"rules"`
}

// RegisterMachineResponse returns the machine and its one-time bearer token.
type RegisterMachineResponse struct {
	Machine Machine `json:"machine"`
	Token   string  `json:"token"`
}

// MachineStatus enriches Machine with live broker presence.
type MachineStatus struct {
	Machine
	Online bool `json:"online"`
}

// ListMachinesResponse lists all registered machines and their online state.
type ListMachinesResponse struct {
	Machines []MachineStatus `json:"machines"`
}

// TaskStatusResponse returns a task and its events since the requested cursor.
type TaskStatusResponse struct {
	Task       Task        `json:"task"`
	Events     []TaskEvent `json:"events,omitempty"`
	NextCursor int         `json:"next_cursor"`
}

// CancelTaskRequest cancels a task on behalf of a user.
type CancelTaskRequest struct {
	By UserID `json:"by"`
}

// PromoteRequest promotes a changeset to a protected branch using a grant.
type PromoteRequest struct {
	Changeset ChangesetID `json:"changeset"`
	Target    string      `json:"target"`
	Grant     string      `json:"grant,omitempty"`
	By        UserID      `json:"by,omitempty"`
}

// OKResponse is the standard acknowledgement body for mutation endpoints.
type OKResponse struct {
	OK bool `json:"ok"`
}

// HTTPStatus maps a contract error code to its HTTP status code.
func HTTPStatus(code Code) int {
	switch code {
	case CodeInvalidArgument:
		return http.StatusBadRequest
	case CodeUnauthenticated:
		return http.StatusUnauthorized
	case CodeDenied:
		return http.StatusForbidden
	case CodeNotFound:
		return http.StatusNotFound
	case CodeConflict:
		return http.StatusConflict
	case CodeQuotaExceeded:
		return http.StatusTooManyRequests
	case CodeLeaseLost:
		return http.StatusConflict
	case CodeCancelled:
		return http.StatusConflict
	case CodeMachineOffline, CodeUnavailable:
		return http.StatusServiceUnavailable
	case CodeOutcomeUnknown:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

// CodeFromHTTP maps an HTTP error status code back to a best-fit contract Code.
func CodeFromHTTP(status int) Code {
	switch status {
	case http.StatusBadRequest:
		return CodeInvalidArgument
	case http.StatusUnauthorized:
		return CodeUnauthenticated
	case http.StatusForbidden:
		return CodeDenied
	case http.StatusNotFound:
		return CodeNotFound
	case http.StatusConflict:
		return CodeConflict
	case http.StatusTooManyRequests:
		return CodeQuotaExceeded
	case http.StatusServiceUnavailable:
		return CodeUnavailable
	case http.StatusGatewayTimeout:
		return CodeOutcomeUnknown
	default:
		return CodeInternal
	}
}
