package runnertransport

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestGenerateJITRequestAndSuccess(t *testing.T) {
	req := JITRequest{
		Organization: "Example", RunnerName: "synthetic-runner",
		RunnerGroupID: 7, Labels: []string{"synthetic-label"},
	}
	calls := 0
	result, err := GenerateJIT(context.Background(), req,
		func(_ context.Context, organization string, body JITBody) (JITResponse, error) {
			calls++
			if organization != req.Organization {
				t.Fatal("organization changed")
			}
			encoded, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			const want = `{"name":"synthetic-runner","runner_group_id":7,"work_folder":"_work","labels":["synthetic-label"]}`
			if string(encoded) != want {
				t.Fatalf("unexpected request body: %s", encoded)
			}
			body.Labels[0] = "mutated-copy"
			var response JITResponse
			response.Runner.ID = 42
			response.Runner.Name = req.RunnerName
			response.EncodedJITConfig = "synthetic-configuration"
			return response, nil
		})
	if err != nil || calls != 1 || result.RunnerID != 42 ||
		result.RunnerName != req.RunnerName ||
		result.EncodedJITConfig != "synthetic-configuration" {
		t.Fatal("successful exchange changed")
	}
	if req.Labels[0] != "synthetic-label" {
		t.Fatal("exchange mutated caller labels")
	}
}

func TestGenerateJITInvalidRequestNeverExchanges(t *testing.T) {
	for _, req := range []JITRequest{
		{RunnerName: "runner", RunnerGroupID: 7},
		{Organization: "Example", RunnerGroupID: 7},
		{Organization: "Example", RunnerName: "runner"},
	} {
		calls := 0
		_, err := GenerateJIT(context.Background(), req,
			func(context.Context, string, JITBody) (JITResponse, error) {
				calls++
				return JITResponse{}, nil
			})
		if err == nil || calls != 0 {
			t.Fatal("invalid request reached exchange")
		}
	}
}

func TestGenerateJITExchangeFailureNeverRetries(t *testing.T) {
	sentinel := errors.New("synthetic uncertain exchange")
	calls := 0
	result, err := GenerateJIT(context.Background(),
		JITRequest{Organization: "Example", RunnerName: "runner", RunnerGroupID: 7},
		func(context.Context, string, JITBody) (JITResponse, error) {
			calls++
			return JITResponse{}, sentinel
		})
	if !errors.Is(err, sentinel) || calls != 1 || result != (JITResult{}) {
		t.Fatal("exchange error changed or retried")
	}
}

func TestGenerateJITResponseRefusalRetainsOnlyKnownIdentity(t *testing.T) {
	for _, mode := range []string{"missing_id", "wrong_name", "missing_config"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			var response JITResponse
			response.Runner.ID = 42
			response.Runner.Name = "runner"
			response.EncodedJITConfig = "synthetic-configuration"
			switch mode {
			case "missing_id":
				response.Runner.ID = 0
			case "wrong_name":
				response.Runner.Name = "different"
			case "missing_config":
				response.EncodedJITConfig = ""
			}
			result, err := GenerateJIT(context.Background(),
				JITRequest{Organization: "Example", RunnerName: "runner", RunnerGroupID: 7},
				func(context.Context, string, JITBody) (JITResponse, error) {
					calls++
					return response, nil
				})
			if err == nil || calls != 1 || result.EncodedJITConfig != "" {
				t.Fatal("invalid response accepted or configuration retained")
			}
			if mode == "missing_id" {
				if result != (JITResult{}) {
					t.Fatal("unknown runner identity invented")
				}
			} else if result.RunnerID != 42 ||
				result.RunnerName != response.Runner.Name {
				t.Fatal("known identity discarded")
			}
		})
	}
}
