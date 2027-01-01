package internal

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
)

type deploymentEnvironmentTransport func(*http.Request) (*http.Response, error)

func (f deploymentEnvironmentTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestDeploymentCreateExplicitEnvironmentConfiguration(t *testing.T) {
	for _, value := range []any{nil, "", "  ", 123} {
		raw := map[string]any{"owner": "example", "repo": "fixture", "ref": "main"}
		if value != nil {
			raw["environment"] = value
		}
		if _, err := (&githubPlugin{}).CreateStep("step.gh_deployment_create", "deploy", raw); err == nil || !strings.Contains(err.Error(), "config.environment is required") {
			t.Fatalf("missing or invalid environment accepted: %v", err)
		}
	}
}

func TestDeploymentCreateExplicitResolvedEnvironment(t *testing.T) {
	for _, tc := range []struct {
		name string
		expr string
		data map[string]any
		want string
	}{
		{name: "explicit", expr: "preview-a", want: "preview-a"},
		{name: "second_environment", expr: "customer-b", want: "customer-b"},
		{name: "resolved", expr: "review-{{.environment}}", data: map[string]any{"environment": "42"}, want: "review-42"},
		{name: "missing", expr: "{{.environment}}"},
		{name: "blank", expr: "{{.environment}}", data: map[string]any{"environment": " "}},
		{name: "nil", expr: "{{.environment}}", data: map[string]any{"environment": nil}},
		{name: "non_string", expr: "{{.environment}}", data: map[string]any{"environment": 42}},
		{name: "unresolved_partial", expr: "review-{{.environment}}"},
		{name: "self_reference", expr: "{{.environment}}", data: map[string]any{"environment": "{{.environment}}"}},
		{name: "nested_template", expr: "{{.environment}}", data: map[string]any{"environment": "{{.other}}", "other": "hidden-target"}},
		{name: "malformed", expr: "{{.environment"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			instance, err := (&githubPlugin{}).CreateStep("step.gh_deployment_create", "deploy", map[string]any{"owner": "example", "repo": "fixture", "ref": "main", "environment": tc.expr, "token": "synthetic-token"})
			if err != nil {
				t.Fatal(err)
			}
			step, ok := instance.(*deploymentCreateStep)
			if !ok {
				t.Fatal("registered deployment step has unexpected implementation")
			}
			clients, calls := 0, 0
			step.newClient = func(token string) *SDKClient {
				clients++
				if token != "synthetic-token" {
					t.Fatal("wrong credential fixture")
				}
				return NewSDKClientFromTransport(deploymentEnvironmentTransport(func(req *http.Request) (*http.Response, error) {
					calls++
					if req.Method != http.MethodPost || req.URL.Path != "/repos/example/fixture/deployments" {
						t.Fatalf("unexpected request: %s %s", req.Method, req.URL.Path)
					}
					var body struct {
						Environment string `json:"environment"`
					}
					if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body.Environment != tc.want {
						t.Fatalf("wrong environment in deployment request: %v", err)
					}
					payload, _ := json.Marshal(map[string]any{"id": 7, "environment": body.Environment, "ref": "main", "sha": strings.Repeat("a", 40), "url": "https://api.github.com/repos/example/fixture/deployments/7"})
					return &http.Response{StatusCode: 201, Status: "201 Created", Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(string(payload))), Request: req}, nil
				}))
			}
			result, err := step.Execute(context.Background(), tc.data, nil, nil, nil, nil)
			if err != nil || result == nil {
				t.Fatalf("unexpected execution: %v", err)
			}
			if tc.want == "" {
				if !result.StopPipeline || clients != 0 || calls != 0 {
					t.Fatalf("invalid environment caused effect: clients=%d calls=%d", clients, calls)
				}
				return
			}
			if result.StopPipeline || clients != 1 || calls != 1 || result.Output["environment"] != tc.want {
				t.Fatalf("explicit environment failed: clients=%d calls=%d", clients, calls)
			}
		})
	}
}

func TestDeploymentCreateRegisteredEnvironmentSchema(t *testing.T) {
	raw, err := os.ReadFile("../plugin.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		StepSchemas []struct {
			Type         string `json:"type"`
			ConfigFields []struct {
				Key          string          `json:"key"`
				Required     bool            `json:"required"`
				DefaultValue json.RawMessage `json:"defaultValue"`
			} `json:"configFields"`
		} `json:"stepSchemas"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, step := range manifest.StepSchemas {
		if step.Type != "step.gh_deployment_create" {
			continue
		}
		for _, field := range step.ConfigFields {
			if field.Key == "environment" {
				found++
				if !field.Required || field.DefaultValue != nil {
					t.Fatal("registered environment must be required without default")
				}
			}
		}
	}
	if found != 1 {
		t.Fatal("registered environment schema not unique")
	}
}
