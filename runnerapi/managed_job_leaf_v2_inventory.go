package runnerapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"
)

// Same-live observational inventory, not durable attempt evidence, a
// reservation, registration authority, proof of exclusive group membership,
// or proof that the API exposes inherited enterprise resources. The caller
// must independently qualify the latter visibility before any effect.
type managedJobLeafV2Inventory struct {
	RequestDigest, PolicyDigest string
	PriorIDs                    []int64
	ObservedID                  int64
}

type v2InventoryGroup struct {
	ID                 int64
	Name, Visibility   string
	Public             *bool    `json:"allows_public_repositories"`
	Restricted         *bool    `json:"restricted_to_workflows"`
	Selected           []string `json:"selected_workflows"`
	Default, Inherited *bool
}
type v2InventoryLabel struct {
	ID         int64
	Name, Type string
}
type v2InventoryRunner struct {
	ID           int64
	Name, Status string
	Busy         *bool
	Labels       []v2InventoryLabel
}

func validV2InventoryName(s string, max int) bool {
	if len(s) == 0 || len(s) > max || strings.TrimSpace(s) != s {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

// This private helper accepts a previously verified, exact selected raw
// request and trusted control-plane scope. It recompiles the request and
// never creates a credential, runner, job or lease. A nonzero observedID
// is synthetic/readback input for the post-effect comparison only.
func observeManagedJobLeafV2Inventory(ctx context.Context, raw []byte, policy ManagedJobLeafV2Policy, credential InstallationCredential, transport http.RoundTripper, prior []int64, observedID int64) (managedJobLeafV2Inventory, error) {
	fail := func(err error) (managedJobLeafV2Inventory, error) { return managedJobLeafV2Inventory{}, err }
	if ctx == nil || transport == nil {
		return fail(ErrQueuedDemandUncertain)
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	compiled, err := CompileManagedQueuedWorkflowInputV2(raw)
	if err != nil || compiled.Target.Event != "push" {
		return fail(ErrQueuedDemandUncertain)
	}
	p, digest, ok := freezeManagedJobLeafV2Policy(policy, compiled)
	if !ok {
		return fail(ErrQueuedDemandUncertain)
	}
	owner, repositoryName, _, _ := parseRepository(p.Repository)
	validCredential := func() bool {
		return managedJobLeafV2CredentialValid(credential, p, owner) && credential.scope.runnersRead
	}
	if !validCredential() {
		return fail(ErrQueuedDemandUnavailable)
	}
	// Post comparison is only with the exact same-live pre-observation. No
	// guessed old ID, unknown negative ID or unrelated preimage accepted.
	prior = slices.Clone(prior)
	if observedID < 0 || (observedID == 0 && prior != nil) || len(prior) > 100 {
		return fail(ErrQueuedDemandUncertain)
	}
	if observedID > 0 {
		if prior == nil || slices.Contains(prior, observedID) {
			return fail(ErrQueuedDemandUncertain)
		}
		for i, id := range prior {
			if id <= 0 || (i > 0 && prior[i-1] >= id) {
				return fail(ErrQueuedDemandUncertain)
			}
		}
	}
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	work, expire := context.WithDeadline(work, credential.expires)
	defer expire()
	client := &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	base := fmt.Sprintf("%s/orgs/%s/actions", defaultGitHubAPIBaseURL, url.PathEscape(owner))
	page := url.Values{"per_page": {"100"}, "page": {"1"}}
	get := func(path, key string, visible bool) ([]json.RawMessage, error) {
		query := url.Values{"per_page": page["per_page"], "page": page["page"]}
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
	rows, err := get("/runner-groups", "runner_groups", false)
	if err != nil {
		return fail(err)
	}
	groups, err := decodeV2InventoryGroups(rows)
	if err != nil {
		return fail(err)
	}
	target, ok := groups[p.GroupID]
	if !ok || !exactV2InventoryGroup(target, p) {
		return fail(ErrQueuedDemandUncertain)
	}
	rows, err = get("/runner-groups", "runner_groups", true)
	if err != nil {
		return fail(err)
	}
	visible, err := decodeV2InventoryGroups(rows)
	if err != nil {
		return fail(err)
	}
	if _, ok := visible[p.GroupID]; !ok {
		return fail(ErrQueuedDemandUncertain)
	}
	for id, g := range visible {
		if old, ok := groups[id]; !ok || !reflect.DeepEqual(old, g) {
			return fail(ErrQueuedDemandUncertain)
		}
	}
	groupPath := fmt.Sprintf("/runner-groups/%d", p.GroupID)
	rows, err = get(groupPath+"/repositories", "repositories", false)
	if err != nil {
		return fail(err)
	}
	reader := managedJobLeafV2Reader{policy: p}
	if len(rows) != 1 || !reader.exactRepository(rows[0]) {
		return fail(ErrQueuedDemandUncertain)
	}
	rows, err = get("/runners", "runners", false)
	if err != nil {
		return fail(err)
	}
	org, err := decodeV2InventoryRunners(rows)
	if err != nil {
		return fail(err)
	}
	rows, err = get(groupPath+"/runners", "runners", false)
	if err != nil {
		return fail(err)
	}
	members, err := decodeV2InventoryRunners(rows)
	if err != nil {
		return fail(err)
	}
	for id, m := range members {
		if r, ok := org[id]; !ok || !sameV2InventoryRunner(r, m) {
			return fail(ErrQueuedDemandUncertain)
		}
	}
	marker := v2LeafMarker(p.RepositoryID, compiled.Target.RunID, compiled.Target.Attempt, compiled.JobSlot)
	name := compiled.Spec.RunnerName
	for id, r := range org {
		if id == observedID {
			continue
		}
		if inventoryRunnerCollision(r, name, marker) {
			return fail(ErrQueuedDemandUncertain)
		}
	}
	ids := make([]int64, 0, len(org))
	if observedID > 0 {
		r, ok := org[observedID]
		m, inGroup := members[observedID]
		if !ok || !inGroup || !exactV2InventoryCreatedRunner(r, compiled, marker) || !exactV2InventoryCreatedRunner(m, compiled, marker) {
			return fail(ErrQueuedDemandUncertain)
		}
		ids = prior
	} else {
		for id := range org {
			ids = append(ids, id)
		}
		slices.Sort(ids)
	}
	if err := work.Err(); err != nil {
		return fail(err)
	}
	if !validCredential() {
		return fail(ErrQueuedDemandUnavailable)
	}
	return managedJobLeafV2Inventory{RequestDigest: compiled.RequestDigest, PolicyDigest: digest, PriorIDs: ids, ObservedID: observedID}, nil
}

func decodeV2InventoryGroups(rows []json.RawMessage) (map[int64]v2InventoryGroup, error) {
	out := make(map[int64]v2InventoryGroup, len(rows))
	// Names are unique within their scope. The API can legitimately
	// return both local and enterprise-inherited Default rows; their IDs
	// and inherited flags remain distinct. Nondefault ambiguity is refused.
	names := map[string]map[bool]bool{}
	for _, row := range rows {
		var g v2InventoryGroup
		if _, err := runnerObservationObject(row, "id", "name", "visibility", "allows_public_repositories", "restricted_to_workflows", "selected_workflows", "default", "inherited"); err != nil || json.Unmarshal(row, &g) != nil || g.ID <= 0 || !validV2InventoryName(g.Name, 100) || g.Public == nil || g.Restricted == nil || g.Default == nil || g.Inherited == nil || g.Selected == nil || len(g.Selected) > 100 {
			return nil, ErrQueuedDemandUncertain
		}
		switch g.Visibility {
		case "all", "private", "selected":
		default:
			return nil, ErrQueuedDemandUncertain
		}
		if *g.Restricted != (len(g.Selected) > 0) {
			return nil, ErrQueuedDemandUncertain
		}
		seen := map[string]bool{}
		for _, s := range g.Selected {
			if !validV2InventoryName(s, 512) || seen[s] {
				return nil, ErrQueuedDemandUncertain
			}
			seen[s] = true
		}
		slices.Sort(g.Selected)
		key := runnerObservationLabelKey(g.Name)
		if _, ok := out[g.ID]; ok {
			return nil, ErrQueuedDemandUncertain
		}
		scopes := names[key]
		if scopes == nil {
			scopes = map[bool]bool{}
			names[key] = scopes
		}
		if _, exists := scopes[*g.Inherited]; exists {
			return nil, ErrQueuedDemandUncertain
		}
		for _, otherDefault := range scopes {
			if key != runnerObservationLabelKey("Default") || !*g.Default || !otherDefault {
				return nil, ErrQueuedDemandUncertain
			}
		}
		out[g.ID] = g
		scopes[*g.Inherited] = *g.Default
	}
	return out, nil
}
func exactV2InventoryGroup(g v2InventoryGroup, p ManagedJobLeafV2Policy) bool {
	return exactSelectedInventoryGroup(g, p.GroupID, p.GroupName, p.Repository, p.Path, p.Ref)
}

func exactSelectedInventoryGroup(g v2InventoryGroup, groupID int64, groupName, repository, path, ref string) bool {
	if g.ID != groupID || g.Name != groupName || g.Visibility != "selected" || g.Public == nil || *g.Public || g.Restricted == nil || !*g.Restricted || g.Default == nil || *g.Default || g.Inherited == nil || *g.Inherited || len(g.Selected) != 1 {
		return false
	}
	repo, wf, ok := splitSelectedWorkflow(g.Selected[0])
	return ok && strings.EqualFold(repo, repository) && ".github/workflows/"+wf == path+"@"+ref
}
func decodeV2InventoryRunners(rows []json.RawMessage) (map[int64]v2InventoryRunner, error) {
	out := make(map[int64]v2InventoryRunner, len(rows))
	names := map[string]bool{}
	for _, row := range rows {
		fields, err := runnerObservationObject(row, "id", "name", "status", "busy", "labels")
		var r v2InventoryRunner
		if err != nil || json.Unmarshal(row, &r) != nil || r.ID <= 0 || !validV2InventoryName(r.Name, 100) || r.Busy == nil || (r.Status != "online" && r.Status != "offline") || r.Labels == nil || len(r.Labels) > maxPreflightExistingLabels {
			return nil, ErrQueuedDemandUncertain
		}
		var labelRows []json.RawMessage
		if json.Unmarshal(fields["labels"], &labelRows) != nil {
			return nil, ErrQueuedDemandUncertain
		}
		seen := map[string]bool{}
		seenIDs := map[int64]bool{}
		for i, l := range r.Labels {
			fields, err := runnerObservationObject(labelRows[i], "id", "name", "type")
			var id *int64
			if err != nil || json.Unmarshal(fields["id"], &id) != nil || id == nil || *id != l.ID || l.ID < 0 || !validV2InventoryName(l.Name, 100) || (l.Type != "read-only" && l.Type != "custom") {
				return nil, ErrQueuedDemandUncertain
			}
			// GitHub can report an explicitly unavailable label ID as zero
			// for both read-only and custom labels. Names (case-insensitive)
			// and types still identify the label in this read-only inventory.
			// Never fabricate an ID or accept a repeated positive ID.
			key := runnerObservationLabelKey(l.Name)
			if seen[key] || (l.ID > 0 && seenIDs[l.ID]) {
				return nil, ErrQueuedDemandUncertain
			}
			seen[key] = true
			if l.ID > 0 {
				seenIDs[l.ID] = true
			}
		}
		slices.SortFunc(r.Labels, func(a, b v2InventoryLabel) int {
			return strings.Compare(runnerObservationLabelKey(a.Name), runnerObservationLabelKey(b.Name))
		})
		key := runnerObservationLabelKey(r.Name)
		if _, ok := out[r.ID]; ok || names[key] {
			return nil, ErrQueuedDemandUncertain
		}
		out[r.ID] = r
		names[key] = true
	}
	return out, nil
}
func sameV2InventoryRunner(a, b v2InventoryRunner) bool {
	if a.ID != b.ID || a.Name != b.Name || a.Status != b.Status || *a.Busy != *b.Busy || len(a.Labels) != len(b.Labels) {
		return false
	}
	for i, l := range a.Labels {
		other := b.Labels[i]
		if l.ID != other.ID || l.Type != other.Type || runnerObservationLabelKey(l.Name) != runnerObservationLabelKey(other.Name) {
			return false
		}
	}
	return true
}
func inventoryRunnerCollision(r v2InventoryRunner, name, marker string) bool {
	match := func(s string) bool {
		k := runnerObservationLabelKey(s)
		return k == runnerObservationLabelKey(name) || k == runnerObservationLabelKey(marker)
	}
	if match(r.Name) {
		return true
	}
	for _, l := range r.Labels {
		if match(l.Name) {
			return true
		}
	}
	return false
}
func exactV2InventoryCreatedRunner(r v2InventoryRunner, c ManagedQueuedWorkflowV2, marker string) bool {
	if r.Name != c.Spec.RunnerName || r.Status != "offline" || *r.Busy {
		return false
	}
	names := make([]string, 0, len(r.Labels))
	literalMarker, literalName := false, false
	for _, l := range r.Labels {
		names = append(names, l.Name)
		if l.Name == marker && l.Type == "custom" {
			literalMarker = true
		}
		if l.Name == c.Spec.RunnerName && l.Type == "custom" {
			literalName = true
		}
	}
	return literalMarker && literalName && exactRunnerObservationLabels(c.Spec.Labels, names)
}
