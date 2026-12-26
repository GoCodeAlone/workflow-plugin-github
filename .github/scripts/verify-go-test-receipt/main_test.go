package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestVerifyReceipt(t *testing.T) {
	const pkg = "example/runner"
	e := func(action, name string) event { return event{Package: pkg, Test: name, Action: action} }
	start, finish := e("start", ""), e("pass", "")
	aRun, aPass := e("run", "TestA"), e("pass", "TestA")
	bRun, bPass := e("run", "TestB"), e("pass", "TestB")
	cRun, cPass := e("run", "TestB/positive"), e("pass", "TestB/positive")
	for _, tc := range []struct {
		name   string
		events []event
		bad    bool
	}{
		{"green with unrelated opt-in skip", []event{start, aRun, aPass, bRun, cRun, cPass, bPass, e("skip", "TestOptional"), finish}, false},
		{"missing root", []event{start, aRun, aPass, finish}, true},
		{"missing positive subtest", []event{start, aRun, aPass, bRun, bPass, finish}, true},
		{"skipped root despite green package", []event{start, e("skip", "TestA"), bRun, cRun, cPass, bPass, finish}, true},
		{"skipped other required subtree member", []event{start, aRun, aPass, bRun, e("run", "TestB/other"), e("skip", "TestB/other"), cRun, cPass, bPass, finish}, true},
		{"failed root", []event{start, aRun, e("fail", "TestA"), bRun, cRun, cPass, bPass, finish}, true},
		{"failed package", []event{start, aRun, aPass, bRun, cRun, cPass, bPass, e("fail", "")}, true},
		{"truncated receipt", []event{start, aRun, aPass, bRun, cRun, cPass, bPass}, true},
		{"test pass without run", []event{start, aPass, bRun, cRun, cPass, bPass, finish}, true},
		{"duplicate pass", []event{start, aRun, aPass, aPass, bRun, cRun, cPass, bPass, finish}, true},
		{"wrong package", []event{start, {Package: "other/runner", Test: "TestA", Action: "run"}, {Package: "other/runner", Test: "TestA", Action: "pass"}, bRun, cRun, cPass, bPass, finish}, true},
		{"test output is not a pass", []event{start, aRun, e("output", "TestA"), bRun, cRun, cPass, bPass, finish}, true},
		{"incomplete subtree", []event{start, aRun, aPass, bRun, cRun, cPass, e("run", "TestB/unfinished"), bPass, finish}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var receipt strings.Builder
			enc := json.NewEncoder(&receipt)
			for _, event := range tc.events {
				if err := enc.Encode(event); err != nil {
					t.Fatal(err)
				}
			}
			err := verifyReceipt(strings.NewReader(receipt.String()), pkg, []string{"TestA", "TestB", "TestB/positive"})
			if (err != nil) != tc.bad {
				t.Fatalf("unexpected verification result: %v", err)
			}
		})
	}
}

func TestInvalidReceipt(t *testing.T) {
	for _, input := range []string{"", "not json", "{}", `{"Action":"start","Package":"example/runner"}` + "\n{bad json"} {
		if err := verifyReceipt(strings.NewReader(input), "example/runner", []string{"TestA"}); err == nil {
			t.Fatal("invalid receipt accepted")
		}
	}
	if err := verifyReceipt(strings.NewReader(""), "example/runner", []string{"TestA", "TestA"}); err == nil {
		t.Fatal("duplicate required name accepted")
	}
}
