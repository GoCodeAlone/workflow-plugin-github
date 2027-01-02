package runnerapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"
)

// RunnerGroupWorkflowState is an independently reviewed exact workflow state
// for a read-only nonoccupancy observation.
type RunnerGroupWorkflowState string

const (
	RunnerGroupWorkflowActive           RunnerGroupWorkflowState = "active"
	RunnerGroupWorkflowDisabledManually RunnerGroupWorkflowState = "disabled_manually"
)

// RunnerGroupNonoccupancyScope is independently reviewed owner configuration,
// not a job, operation, or request-controlled authorization. This observation
// supports one exact selected private repository/workflow/ref per group.
// An omitted ExpectedWorkflowState retains the original active requirement.
// A nonempty expected state is part of the scope digest, not inferred from GitHub.
type RunnerGroupNonoccupancyScope struct {
	Organization             string
	GroupID                  int64
	GroupName                string
	Repository               string
	RepositoryID, WorkflowID int64
	WorkflowPath, Ref        string
	RunnerAliases            []string                 // exact owner-derived names/labels; explicit empty allowed
	ExpectedWorkflowState    RunnerGroupWorkflowState `json:",omitempty"`
}

// RunnerGroupNonoccupancy is local, current provider registry evidence only.
// A successful observation proves the scoped group was empty and the complete
// observed organization inventory contained no supplied runner name/label
// alias. It is not historical no-start, job outcome, registration, exclusive
// ownership, or authorization. GitHub reads do not form an atomic snapshot.
type RunnerGroupNonoccupancy struct {
	ScopeSHA256              string
	ObservedFrom, ObservedAt time.Time
}

// ObserveRunnerGroupNonoccupancy only reads a fixed provider origin and exact
// reviewed group/repository/workflow scope. The existing resolver may issue a
// scoped read-only token; no runner, job or repository mutation is sent.
// Reuse the published strict inventory
// validators; incomplete or ambiguous pages are never zero. The owner must
// separately establish visibility, prevent new work and recheck canonical
// state/authority around this observation. No raw aliases or records returned.
func ObserveRunnerGroupNonoccupancy(ctx context.Context, binding InstallationBinding, scope RunnerGroupNonoccupancyScope, resolve InstallationCredentialResolver, transport http.RoundTripper) (RunnerGroupNonoccupancy, error) {
	var zero RunnerGroupNonoccupancy
	refuse := func() (RunnerGroupNonoccupancy, error) { return zero, ErrQueuedDemandUncertain }
	expectedState := scope.ExpectedWorkflowState
	if expectedState == "" {
		expectedState = RunnerGroupWorkflowActive
	}
	if expectedState != RunnerGroupWorkflowActive && expectedState != RunnerGroupWorkflowDisabledManually {
		return refuse()
	}
	org, err := parseOrganization(scope.Organization)
	owner, repositoryName, _, repoErr := parseRepository(scope.Repository)
	if ctx == nil || ctx.Err() != nil || !binding.valid() || resolve == nil || transport == nil ||
		err != nil || org != scope.Organization || !approvedOrganization.MatchString(org) || repoErr != nil || !strings.EqualFold(owner, org) ||
		scope.GroupID <= 0 || !validV2InventoryName(scope.GroupName, 100) || strings.EqualFold(scope.GroupName, "Default") ||
		!validQueuedWorkflowScope(scope.Repository, scope.RepositoryID, scope.WorkflowID, scope.WorkflowPath, scope.Ref) ||
		scope.RunnerAliases == nil || len(scope.RunnerAliases) > 64 {
		return refuse()
	}
	scope.RunnerAliases = slices.Clone(scope.RunnerAliases)
	aliases := map[string]bool{}
	for _, alias := range scope.RunnerAliases {
		key := runnerObservationLabelKey(alias)
		if !validV2InventoryName(alias, 100) || aliases[key] {
			return refuse()
		}
		aliases[key] = true
	}
	slices.Sort(scope.RunnerAliases)
	raw, err := json.Marshal(struct {
		Domain  string
		Binding InstallationBinding
		Scope   RunnerGroupNonoccupancyScope
	}{"github.runner-group-nonoccupancy.v1", binding, scope})
	if err != nil {
		return refuse()
	}
	digest := sha256.Sum256(raw)
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	credential, err := resolve(work, binding)
	valid := func() bool {
		return singleRepositoryObservationCredential(credential, binding, org, scope.RepositoryID) &&
			credential.scope.runnersRead && credential.scope.allGrantsRead && !credential.scope.runnersWrite && work.Err() == nil
	}
	if err != nil || !valid() {
		return zero, ErrQueuedDemandUnavailable
	}
	work, expire := context.WithDeadline(work, credential.expires)
	defer expire()
	client := &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	from := time.Now().UTC()
	base := fmt.Sprintf("%s/orgs/%s/actions", defaultGitHubAPIBaseURL, url.PathEscape(org))
	repoBase := defaultGitHubAPIBaseURL + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repositoryName)
	get := func(path, key string, visible bool) ([]json.RawMessage, error) {
		query := url.Values{"per_page": {"100"}, "page": {"1"}}
		if visible {
			// The organization-scoped filter takes the repository name, not owner/name.
			query.Set("visible_to_repository", repositoryName)
		}
		data, err := readStrictGitHubObservation(work, client, base+path+"?"+query.Encode(), credential.token)
		if err != nil {
			return nil, err
		}
		return completeQueuedInventory(data, key, 100)
	}
	// Confirm current workflow ID/path and exact private repository account.
	data, err := readStrictGitHubObservation(work, client, repoBase, credential.token)
	if err != nil {
		return zero, err
	}
	if !exactInventoryRepository(data, scope.RepositoryID, scope.Repository, binding.AccountID) {
		return refuse()
	}
	data, err = readStrictGitHubObservation(work, client, fmt.Sprintf("%s/actions/workflows/%d", repoBase, scope.WorkflowID), credential.token)
	if err != nil {
		return zero, err
	}
	if !exactInventoryWorkflowState(data, scope.WorkflowID, scope.WorkflowPath, expectedState) {
		return refuse()
	}

	rows, err := get("/runner-groups", "runner_groups", false)
	if err != nil {
		return zero, err
	}
	groups, err := decodeV2InventoryGroups(rows)
	if err != nil {
		return zero, err
	}
	target, ok := groups[scope.GroupID]
	if !ok || !exactSelectedInventoryGroup(target, scope.GroupID, scope.GroupName, scope.Repository, scope.WorkflowPath, scope.Ref) {
		return refuse()
	}
	rows, err = get("/runner-groups", "runner_groups", true)
	if err != nil {
		return zero, err
	}
	visible, err := decodeV2InventoryGroups(rows)
	if err != nil {
		return zero, err
	}
	if _, ok := visible[scope.GroupID]; !ok {
		return refuse()
	}
	for id, group := range visible {
		if old, ok := groups[id]; !ok || !reflect.DeepEqual(old, group) {
			return refuse()
		}
	}
	groupPath := fmt.Sprintf("/runner-groups/%d", scope.GroupID)
	rows, err = get(groupPath+"/repositories", "repositories", false)
	if err != nil {
		return zero, err
	}
	if len(rows) != 1 || !exactInventoryRepository(rows[0], scope.RepositoryID, scope.Repository, binding.AccountID) {
		return refuse()
	}
	rows, err = get("/runners", "runners", false)
	if err != nil {
		return zero, err
	}
	runners, err := decodeV2InventoryRunners(rows)
	if err != nil {
		return zero, err
	}
	for _, runner := range runners {
		for _, alias := range scope.RunnerAliases {
			if inventoryRunnerCollision(runner, alias, alias) {
				return refuse()
			}
		}
	}
	rows, err = get(groupPath+"/runners", "runners", false)
	if err != nil {
		return zero, err
	}
	members, err := decodeV2InventoryRunners(rows)
	if err != nil {
		return zero, err
	}
	if len(members) != 0 || !valid() {
		return refuse()
	}
	at := time.Now().UTC()
	if at.Before(from) {
		return refuse()
	}
	return RunnerGroupNonoccupancy{ScopeSHA256: hex.EncodeToString(digest[:]), ObservedFrom: from, ObservedAt: at}, nil
}
