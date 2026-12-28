package runnerapi

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// ManagedJobLeafV2Policy is independently reviewed server configuration,
// never a job-supplied policy. Slots maps every fixed non-matrix source slot
// to its exact unique GitHub display name. The caller must review the entire
// pinned workflow and marker contract; this verifier does not parse YAML.
type ManagedJobLeafV2Policy struct {
	Binding                              InstallationBinding
	Repository                           string
	RepositoryID, WorkflowID, GroupID    int64
	Path, Ref, GroupName, BlobID, SHA256 string
	Slots                                map[string]string
	BaseLabels                           []string
}

// ManagedJobLeafV2Verification records successive bounded observations, not a
// reservation, group-wide entitlement, actual assignment or JIT authority.
type ManagedJobLeafV2Verification struct {
	Target                                      QueuedJobTarget
	RequestDigest, PolicyDigest, BlobID, SHA256 string
	GroupID                                     int64
	ObservedAt                                  time.Time
}

// VerifyManagedJobLeafV2 is GET-only. It accepts an already-issued credential
// with exact scope verified by the existing approved installation resolver;
// it never issues a credential, selects a job, registers a runner or dispatches.
// The supplied policy and transport are trusted control-plane inputs.
func VerifyManagedJobLeafV2(ctx context.Context, raw []byte, policy ManagedJobLeafV2Policy, credential InstallationCredential, transport http.RoundTripper) (ManagedJobLeafV2Verification, error) {
	fail := func(err error) (ManagedJobLeafV2Verification, error) { return ManagedJobLeafV2Verification{}, err }
	if ctx == nil || transport == nil {
		return fail(ErrQueuedDemandUncertain)
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	compiled, err := CompileManagedQueuedWorkflowInputV2(raw)
	if err != nil {
		return fail(ErrQueuedDemandUncertain)
	}
	p, digest, ok := freezeManagedJobLeafV2Policy(policy, compiled)
	if !ok {
		return fail(ErrQueuedDemandUncertain)
	}
	owner, repo, _, _ := parseRepository(p.Repository)
	if !managedJobLeafV2CredentialValid(credential, p, owner) {
		return fail(ErrQueuedDemandUnavailable)
	}
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	work, expire := context.WithDeadline(work, credential.expires)
	defer expire()
	v := managedJobLeafV2Reader{policy: p, compiled: compiled, base: fmt.Sprintf("%s/repos/%s/%s", defaultGitHubAPIBaseURL, url.PathEscape(owner), url.PathEscape(repo)), group: fmt.Sprintf("%s/orgs/%s/actions/runner-groups/%d", defaultGitHubAPIBaseURL, url.PathEscape(owner), p.GroupID), token: credential.token, client: &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	first, err := v.observe(work)
	if err != nil {
		return fail(err)
	}
	second, err := v.observe(work)
	if err != nil {
		return fail(err)
	}
	if err := work.Err(); err != nil {
		return fail(err)
	}
	if !managedJobLeafV2CredentialValid(credential, p, owner) || !reflect.DeepEqual(first, second) {
		return fail(ErrQueuedDemandUncertain)
	}
	return ManagedJobLeafV2Verification{Target: compiled.Target, RequestDigest: compiled.RequestDigest, PolicyDigest: digest, BlobID: p.BlobID, SHA256: p.SHA256, GroupID: p.GroupID, ObservedAt: time.Now().UTC()}, nil
}

func managedJobLeafV2CredentialValid(c InstallationCredential, p ManagedJobLeafV2Policy, owner string) bool {
	return c.binding == p.Binding && strings.EqualFold(c.organization, owner) && strings.TrimSpace(c.token) != "" && time.Now().Before(c.expires) && c.scope != nil && c.scope.actionsRead && c.scope.contentsRead && slices.Equal(c.scope.repositoryIDs, []int64{p.RepositoryID})
}

func freezeManagedJobLeafV2Policy(p ManagedJobLeafV2Policy, c ManagedQueuedWorkflowV2) (ManagedJobLeafV2Policy, string, bool) {
	fail := func() (ManagedJobLeafV2Policy, string, bool) { return ManagedJobLeafV2Policy{}, "", false }
	owner, repo, canonical, err := parseRepository(p.Repository)
	if err != nil || p.Repository != owner+"/"+repo || !p.Binding.valid() || !strings.EqualFold(p.Repository, c.Target.Repository) || p.RepositoryID != c.Target.RepositoryID || p.WorkflowID != c.Target.WorkflowID || p.Path != c.Target.WorkflowPath || p.Ref != c.Target.Ref || p.Ref != "refs/heads/main" || p.GroupID != c.RunnerGroupID || p.GroupName != c.Spec.RunnerGroup || !isFullGitSHA(p.BlobID) || p.BlobID != strings.ToLower(p.BlobID) || !validManagedJobBlobSHA(p.SHA256) || p.SHA256 != c.WorkflowBlobSHA256 || len(p.Slots) == 0 || len(p.Slots) > 100 || len(p.BaseLabels) != 5 {
		return fail()
	}
	p.Repository = canonical
	p.Slots = maps.Clone(p.Slots)
	p.BaseLabels = slices.Clone(p.BaseLabels)
	if p.Slots[c.JobSlot] == "" || !exactRunnerObservationLabels(c.Target.Labels, append(slices.Clone(p.BaseLabels), v2LeafMarker(p.RepositoryID, c.Target.RunID, c.Target.Attempt, c.JobSlot))) {
		return fail()
	}
	names := map[string]bool{}
	for slot, name := range p.Slots {
		if !validManagedJobSlot(slot) || len(name) == 0 || len(name) > 128 || strings.TrimSpace(name) != name || !utf8.ValidString(name) || strings.ContainsAny(name, "\x00\r\n\t") || names[name] {
			return fail()
		}
		names[name] = true
	}
	for i, label := range p.BaseLabels {
		p.BaseLabels[i] = runnerObservationLabelKey(label)
	}
	slices.Sort(p.BaseLabels)
	// The existing compiler validates all exact base labels; the policy's
	// five labels above must be exactly that same tuple.
	data, err := json.Marshal(p)
	if err != nil {
		return fail()
	}
	return p, fmt.Sprintf("%x", sha256.Sum256(append([]byte("github.managed-job-leaf-v2-policy.v1\x00"), data...))), true
}

func v2LeafMarker(repo, run, attempt int64, slot string) string {
	return fmt.Sprintf("wfc-job-v2-%d-%d-%d-%s", repo, run, attempt, slot)
}

type managedJobLeafV2Reader struct {
	policy             ManagedJobLeafV2Policy
	compiled           ManagedQueuedWorkflowV2
	base, group, token string
	client             *http.Client
}
type v2CensusRun struct {
	RunID, Attempt      int64
	Event, Head, Status string
}
type v2CensusJob struct {
	ID, RunnerID, GroupID                   int64
	Name, Status, Conclusion, Runner, Group string
	Labels                                  []string
}
type v2CensusAttempt struct {
	Run    v2CensusRun
	Source [4]string // root tree, .github tree, workflows tree, exact blob
	Jobs   []v2CensusJob
}

func (v *managedJobLeafV2Reader) get(ctx context.Context, endpoint string) ([]byte, error) {
	return readStrictGitHubObservation(ctx, v.client, endpoint, v.token)
}
func (v *managedJobLeafV2Reader) observe(ctx context.Context) ([]v2CensusAttempt, error) {
	if err := v.verifyAuthority(ctx); err != nil {
		return nil, err
	}
	runs, err := v.census(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]v2CensusAttempt, 0, len(runs))
	seenJobs := map[int64]bool{}
	verifiedHeads := map[string][4]string{}
	found := false
	for _, run := range runs {
		target := v.target(run)
		path := fmt.Sprintf("%s/actions/runs/%d", v.base, run.RunID)
		if err := v.verifyRun(ctx, path, run); err != nil {
			return nil, err
		}
		source, verified := verifiedHeads[run.Head]
		if !verified {
			var err error
			source, err = v.verifySource(ctx, run.Head)
			if err != nil {
				return nil, err
			}
			verifiedHeads[run.Head] = source
		}
		raw, err := v.get(ctx, fmt.Sprintf("%s/attempts/%d/jobs?per_page=100", path, run.Attempt))
		if err != nil {
			return nil, err
		}
		records, err := completeQueuedInventory(raw, "jobs", 100)
		if err != nil {
			return nil, err
		}
		if len(records) != len(v.policy.Slots) {
			return nil, ErrQueuedDemandUncertain
		}
		jobs := make([]v2CensusJob, 0, len(records))
		seenSlots := map[string]bool{}
		for _, record := range records {
			job, ok := decodeObservedAttemptJob(record, target)
			fields, ferr := runnerObservationObject(record, "name")
			var name string
			if !ok || ferr != nil || json.Unmarshal(fields["name"], &name) != nil || name == "" || seenJobs[job.ID] || !knownQueuedJobAssignment(job) {
				return nil, ErrQueuedDemandUncertain
			}
			seenJobs[job.ID] = true
			slot := ""
			for s, n := range v.policy.Slots {
				if n == name {
					slot = s
					break
				}
			}
			if slot == "" || seenSlots[slot] {
				return nil, ErrQueuedDemandUncertain
			}
			seenSlots[slot] = true
			marker := v2LeafMarker(v.policy.RepositoryID, run.RunID, run.Attempt, slot)
			if len(marker) > maxManagedJobLeafLabelBytes || !exactRunnerObservationLabels(job.Labels, append(slices.Clone(v.policy.BaseLabels), marker)) || !slices.Contains(job.Labels, marker) {
				return nil, ErrQueuedDemandUncertain
			}
			// All reviewed sibling leaves must be disjoint from the actual
			// registration inventory, not assumed disjoint by requested group.
			compatible := true
			for _, label := range job.Labels {
				if !slices.ContainsFunc(v.compiled.Spec.Labels, func(s string) bool { return runnerObservationLabelKey(s) == runnerObservationLabelKey(label) }) {
					compatible = false
					break
				}
			}
			selected := run.RunID == v.compiled.Target.RunID && run.Attempt == v.compiled.Target.Attempt && job.ID == v.compiled.Target.JobID
			if selected {
				if found || slot != v.compiled.JobSlot || run.Event != v.compiled.Target.Event || run.Head != v.compiled.Target.HeadSHA || !compatible || !isQueuedUnassignedJob(job, v.compiled.Target.Labels) {
					return nil, ErrQueuedDemandUncertain
				}
				found = true
			} else if compatible {
				return nil, ErrQueuedDemandAmbiguous
			}
			labels := slices.Clone(job.Labels)
			for i, label := range labels {
				labels[i] = runnerObservationLabelKey(label)
			}
			slices.Sort(labels)
			jobs = append(jobs, v2CensusJob{ID: job.ID, RunnerID: job.RunnerID, GroupID: job.RunnerGroupID, Name: name, Status: job.Status, Conclusion: job.Conclusion, Runner: job.RunnerName, Group: job.RunnerGroupName, Labels: labels})
		}
		if err := v.verifyRun(ctx, path, run); err != nil {
			return nil, err
		}
		slices.SortFunc(jobs, func(a, b v2CensusJob) int {
			if a.ID < b.ID {
				return -1
			}
			if a.ID > b.ID {
				return 1
			}
			return 0
		})
		out = append(out, v2CensusAttempt{Run: run, Source: source, Jobs: jobs})
	}
	if !found {
		return nil, ErrQueuedDemandAbsent
	}
	return out, nil
}
func (v *managedJobLeafV2Reader) target(run v2CensusRun) QueuedJobTarget {
	t := v.compiled.Target
	t.RunID = run.RunID
	t.Attempt = run.Attempt
	t.HeadSHA = run.Head
	t.Event = run.Event
	return t
}
func (v *managedJobLeafV2Reader) census(ctx context.Context) ([]v2CensusRun, error) {
	out := []v2CensusRun{}
	seen := map[int64]bool{}
	for _, status := range []string{"queued", "in_progress", "requested", "waiting", "pending"} {
		q := url.Values{"status": {status}, "per_page": {"20"}, "page": {"1"}}
		raw, err := v.get(ctx, v.base+"/actions/runs?"+q.Encode())
		if err != nil {
			return nil, err
		}
		rows, err := completeQueuedInventory(raw, "workflow_runs", maxQueuedDiscoveryRuns)
		if err != nil {
			return nil, err
		}
		if len(rows)+len(out) > maxQueuedDiscoveryRuns {
			return nil, ErrQueuedDemandIncomplete
		}
		if len(rows) > 0 && status != "queued" && status != "in_progress" {
			return nil, ErrQueuedDemandUncertain
		}
		for _, row := range rows {
			var run GitHubWorkflowRun
			if json.Unmarshal(row, &run) != nil || run.ID <= 0 || run.RunAttempt <= 0 || seen[run.ID] || run.Status != status || run.Conclusion != "" || (run.Event != "push" && run.Event != "workflow_dispatch") || !isFullGitSHA(run.HeadSHA) || run.HeadSHA != strings.ToLower(run.HeadSHA) {
				return nil, ErrQueuedDemandUncertain
			}
			c := v2CensusRun{RunID: run.ID, Attempt: run.RunAttempt, Event: run.Event, Head: run.HeadSHA, Status: run.Status}
			observer := QueuedJobObserver{binding: v.policy.Binding, target: v.target(c)}
			r, ok := observer.decodeRunIdentity(row)
			if !ok || r.Status != status || r.Conclusion != "" {
				return nil, ErrQueuedDemandUncertain
			}
			seen[run.ID] = true
			out = append(out, c)
		}
	}
	slices.SortFunc(out, func(a, b v2CensusRun) int {
		if a.RunID < b.RunID {
			return -1
		}
		if a.RunID > b.RunID {
			return 1
		}
		return 0
	})
	return out, nil
}
func (v *managedJobLeafV2Reader) verifyRun(ctx context.Context, path string, expected v2CensusRun) error {
	raw, err := v.get(ctx, path)
	if err != nil {
		return err
	}
	observer := QueuedJobObserver{binding: v.policy.Binding, target: v.target(expected)}
	run, ok := observer.decodeRunIdentity(raw)
	if !ok || run.Status != expected.Status || run.Conclusion != "" {
		return ErrQueuedDemandUncertain
	}
	return nil
}
func (v *managedJobLeafV2Reader) verifyAuthority(ctx context.Context) error {
	raw, err := v.get(ctx, v.base)
	if err != nil {
		return err
	}
	if !v.exactRepository(raw) {
		return ErrQueuedDemandUncertain
	}
	raw, err = v.get(ctx, fmt.Sprintf("%s/actions/workflows/%d", v.base, v.policy.WorkflowID))
	if err != nil {
		return err
	}
	if _, err = runnerObservationObject(raw, "id", "path", "state"); err != nil {
		return ErrQueuedDemandUncertain
	}
	var wf struct {
		ID          int64
		Path, State string
	}
	if json.Unmarshal(raw, &wf) != nil || wf.ID != v.policy.WorkflowID || wf.Path != v.policy.Path || wf.State != "active" {
		return ErrQueuedDemandUncertain
	}
	raw, err = v.get(ctx, v.group)
	if err != nil {
		return err
	}
	if _, err = runnerObservationObject(raw, "id", "name", "visibility", "allows_public_repositories", "restricted_to_workflows", "selected_workflows", "default", "inherited"); err != nil {
		return ErrQueuedDemandUncertain
	}
	var g struct {
		ID                 int64
		Name, Visibility   string
		Public             *bool    `json:"allows_public_repositories"`
		Restricted         *bool    `json:"restricted_to_workflows"`
		Selected           []string `json:"selected_workflows"`
		Default, Inherited *bool
	}
	if json.Unmarshal(raw, &g) != nil || g.ID != v.policy.GroupID || g.Name != v.policy.GroupName || g.Visibility != "selected" || g.Public == nil || *g.Public || g.Restricted == nil || !*g.Restricted || g.Default == nil || *g.Default || g.Inherited == nil || *g.Inherited || len(g.Selected) != 1 {
		return ErrQueuedDemandUncertain
	}
	selectedRepo, selectedWorkflow, ok := splitSelectedWorkflow(g.Selected[0])
	if !ok || strings.TrimSpace(g.Selected[0]) != g.Selected[0] || !strings.EqualFold(selectedRepo, v.policy.Repository) || ".github/workflows/"+selectedWorkflow != v.policy.Path+"@"+v.policy.Ref {
		return ErrQueuedDemandUncertain
	}
	raw, err = v.get(ctx, v.group+"/repositories?per_page=100")
	if err != nil {
		return err
	}
	rows, err := completeQueuedInventory(raw, "repositories", 100)
	if err != nil {
		return err
	}
	if len(rows) != 1 || !v.exactRepository(rows[0]) {
		return ErrQueuedDemandUncertain
	}
	return nil
}
func (v *managedJobLeafV2Reader) exactRepository(raw []byte) bool {
	fields, err := runnerObservationObject(raw, "id", "full_name", "private", "fork", "owner")
	if err != nil {
		return false
	}
	if _, err := runnerObservationObject(fields["owner"], "id"); err != nil {
		return false
	}
	var r struct {
		ID            int64
		Name          string `json:"full_name"`
		Private, Fork *bool
		Owner         struct{ ID int64 }
	}
	return json.Unmarshal(raw, &r) == nil && r.ID == v.policy.RepositoryID && strings.EqualFold(r.Name, v.policy.Repository) && r.Private != nil && *r.Private && r.Fork != nil && !*r.Fork && r.Owner.ID == v.policy.Binding.AccountID
}
func (v *managedJobLeafV2Reader) verifySource(ctx context.Context, head string) ([4]string, error) {
	raw, err := v.get(ctx, v.base+"/git/commits/"+head)
	if err != nil {
		return [4]string{}, err
	}
	fields, err := runnerObservationObject(raw, "sha", "tree")
	if err != nil {
		return [4]string{}, ErrQueuedDemandUncertain
	}
	tree, err := runnerObservationObject(fields["tree"], "sha")
	var id, root string
	if err != nil || json.Unmarshal(fields["sha"], &id) != nil || id != head || json.Unmarshal(tree["sha"], &root) != nil || !canonicalV2GitSHA(root) {
		return [4]string{}, ErrQueuedDemandUncertain
	}
	filename := strings.TrimPrefix(v.policy.Path, ".github/workflows/")
	if filename == v.policy.Path || strings.Contains(filename, "/") {
		return [4]string{}, ErrQueuedDemandUncertain
	}
	custody := [4]string{root}
	for i, expected := range []struct{ name, mode, typ string }{{".github", "040000", "tree"}, {"workflows", "040000", "tree"}, {filename, "100644", "blob"}} {
		root, err = v.treeEntry(ctx, root, expected.name, expected.mode, expected.typ)
		if err != nil {
			return [4]string{}, err
		}
		if slices.Contains(custody[:i+1], root) {
			return [4]string{}, ErrQueuedDemandUncertain
		}
		custody[i+1] = root
	}
	if root != v.policy.BlobID {
		return [4]string{}, ErrQueuedDemandUncertain
	}
	raw, err = v.get(ctx, v.base+"/contents/.github/workflows/"+url.PathEscape(filename)+"?ref="+head)
	if err != nil {
		return [4]string{}, err
	}
	if _, err = runnerObservationObject(raw, "name", "path", "type", "sha", "size", "encoding", "content"); err != nil {
		return [4]string{}, ErrQueuedDemandUncertain
	}
	var f struct {
		Name, Path, Type, SHA, Encoding, Content string
		Size                                     *int
	}
	if json.Unmarshal(raw, &f) != nil || f.Name != filename || f.Path != v.policy.Path || f.Type != "file" || f.SHA != root || f.Size == nil || *f.Size <= 0 || *f.Size > 128<<10 || f.Encoding != "base64" || len(f.Content) > 256<<10 {
		return [4]string{}, ErrQueuedDemandUncertain
	}
	// Only LF wrapping is permitted; strict decoding alone accepts CR/LF.
	// Re-encoding also rejects alternate encodings, padding or extra bytes.
	encoded := strings.ReplaceAll(f.Content, "\n", "")
	data, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(data) != *f.Size || base64.StdEncoding.EncodeToString(data) != encoded || !utf8.Valid(data) {
		return [4]string{}, ErrQueuedDemandUncertain
	}
	// SHA-1 is only the Git object-format correlation, not the security
	// pin: the independent reviewed SHA-256 must also match.
	h := sha1.New()
	fmt.Fprintf(h, "blob %d\x00", len(data))
	h.Write(data)
	if fmt.Sprintf("%x", h.Sum(nil)) != root || fmt.Sprintf("%x", sha256.Sum256(data)) != v.policy.SHA256 {
		return [4]string{}, ErrQueuedDemandUncertain
	}
	return custody, nil
}
func canonicalV2GitSHA(s string) bool { return isFullGitSHA(s) && s == strings.ToLower(s) }
func (v *managedJobLeafV2Reader) treeEntry(ctx context.Context, id, name, mode, typ string) (string, error) {
	raw, err := v.get(ctx, v.base+"/git/trees/"+id)
	if err != nil {
		return "", err
	}
	if _, err = runnerObservationObject(raw, "sha", "truncated", "tree"); err != nil {
		return "", ErrQueuedDemandUncertain
	}
	var tree struct {
		SHA       string
		Truncated *bool
		Tree      []json.RawMessage
	}
	if json.Unmarshal(raw, &tree) != nil || tree.SHA != id || tree.Truncated == nil || *tree.Truncated || tree.Tree == nil || len(tree.Tree) > 512 {
		return "", ErrQueuedDemandIncomplete
	}
	seen := map[string]bool{}
	found := ""
	for _, row := range tree.Tree {
		if _, err := runnerObservationObject(row, "path", "mode", "type", "sha"); err != nil {
			return "", ErrQueuedDemandUncertain
		}
		var e struct{ Path, Mode, Type, SHA string }
		if json.Unmarshal(row, &e) != nil || e.Path == "" || e.Path == "." || e.Path == ".." || strings.ContainsAny(e.Path, "/\\\x00\r\n") || !canonicalV2GitSHA(e.SHA) || seen[strings.ToLower(e.Path)] {
			return "", ErrQueuedDemandUncertain
		}
		seen[strings.ToLower(e.Path)] = true
		if !(e.Mode == "040000" && e.Type == "tree" || (e.Mode == "100644" || e.Mode == "100755" || e.Mode == "120000") && e.Type == "blob" || e.Mode == "160000" && e.Type == "commit") {
			return "", ErrQueuedDemandUncertain
		}
		if e.Path == name {
			if e.Mode != mode || e.Type != typ || found != "" {
				return "", ErrQueuedDemandUncertain
			}
			found = e.SHA
		}
	}
	if found == "" {
		return "", ErrQueuedDemandUncertain
	}
	return found, nil
}
