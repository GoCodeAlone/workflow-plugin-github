package runnerapi

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// This adapter binds the original prospective fixture to the public pure
// projection without changing its independent assertions.
func freezeV2PolicyFixture(p ManagedJobLeafV2Policy) (ManagedJobLeafV2Policy, string, error) {
	return FreezeManagedJobLeafV2RoutePolicy(p)
}

func v2PolicyProjectionFixture() ManagedJobLeafV2Policy {
	return ManagedJobLeafV2Policy{
		Binding: InstallationBinding{AppID: 1, AccountID: 2, InstallationID: 3, Generation: 1, CredentialRef: "synthetic"},
		Repository: "Example/Private", RepositoryID: 10, WorkflowID: 20, GroupID: 50,
		Path: ".github/workflows/ci.yml", Ref: "refs/heads/main", GroupName: "approved",
		BlobID: strings.Repeat("a", 40), SHA256: strings.Repeat("b", 64),
		Slots: map[string]string{"build": "Build", "test": "Test"},
		BaseLabels: []string{"self-hosted", "linux", "X64", "wfc-ghp-staging", "wfc-ghp-ephemeral"},
	}
}

func assertV2PolicyProjection(t *testing.T, p ManagedJobLeafV2Policy, wantDigest string) {
	t.Helper()
	want, digest, ok := freezeManagedJobLeafV2RoutePolicy(p)
	if !ok || digest == "" || digest != wantDigest {
		t.Fatal("existing policy or observation oracle failed")
	}
	got, gotDigest, err := freezeV2PolicyFixture(p)
	if err != nil || gotDigest != wantDigest || !reflect.DeepEqual(got, want) {
		t.Fatalf("public pure projection disagrees with canonical observation: %v", err)
	}
}

func TestManagedJobLeafV2PolicyProjection(t *testing.T) {
	t.Run("canonical-detached", func(t *testing.T) {
		p := v2PolicyProjectionFixture()
		original := v2PolicyProjectionFixture()
		want, digest, ok := freezeManagedJobLeafV2RoutePolicy(original)
		if !ok || digest == "" {
			t.Fatal("existing canonical policy oracle refused")
		}
		got, gotDigest, err := freezeV2PolicyFixture(p)
		if err != nil || gotDigest != digest || !reflect.DeepEqual(got, want) {
			t.Fatalf("public pure projection refused canonical policy: %v", err)
		}
		if !reflect.DeepEqual(p, original) || got.Repository != "example/private" || !reflect.DeepEqual(got.BaseLabels, []string{"linux", "self-hosted", "wfc-ghp-ephemeral", "wfc-ghp-staging", "x64"}) {
			t.Fatal("input mutated or canonical normalization differs")
		}
		p.Slots["build"] = "Changed"
		p.BaseLabels[0] = "different"
		if !reflect.DeepEqual(got, want) {
			t.Fatal("input mutation changed frozen projection")
		}
		got.Slots["test"] = "Changed again"
		got.BaseLabels[0] = "foreign"
		if p.Slots["test"] != "Test" || p.BaseLabels[0] != "different" {
			t.Fatal("output mutation changed source policy")
		}
		again, againDigest, err := freezeV2PolicyFixture(original)
		if err != nil || againDigest != digest || !reflect.DeepEqual(again, want) {
			t.Fatal("prior output mutation changed a fresh projection")
		}
	})
	t.Run("reordered-equivalent", func(t *testing.T) {
		p := v2PolicyProjectionFixture()
		other := v2PolicyProjectionFixture()
		other.Repository = "example/private"
		other.BaseLabels = []string{"x64", "WFC-GHP-STAGING", "SELF-HOSTED", "WFC-GHP-EPHEMERAL", "LINUX"}
		a, ad, ae := freezeV2PolicyFixture(p)
		b, bd, be := freezeV2PolicyFixture(other)
		if ae != nil || be != nil || ad == "" || ad != bd || !reflect.DeepEqual(a, b) {
			t.Fatal("canonical equivalent policy changed projection")
		}
	})
	for _, tc := range []struct {
		name   string
		mutate func(*ManagedJobLeafV2Policy)
	}{
		{"changed-slot", func(p *ManagedJobLeafV2Policy) { p.Slots["build"] = "Compile" }},
		{"changed-source", func(p *ManagedJobLeafV2Policy) { p.BlobID = strings.Repeat("c", 40) }},
		{"changed-group", func(p *ManagedJobLeafV2Policy) { p.GroupID++ }},
		{"changed-binding", func(p *ManagedJobLeafV2Policy) { p.Binding.Generation++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := v2PolicyProjectionFixture()
			_, before, err := freezeV2PolicyFixture(p)
			if err != nil || before == "" {
				t.Fatal("matched original projection refused")
			}
			tc.mutate(&p)
			want, digest, ok := freezeManagedJobLeafV2RoutePolicy(p)
			if !ok || digest == "" {
				t.Fatal("valid changed policy oracle refused")
			}
			got, after, err := freezeV2PolicyFixture(p)
			if err != nil || after == before || after != digest || !reflect.DeepEqual(got, want) {
				t.Fatal("valid authority change not bound to exact policy digest")
			}
		})
	}
	for _, tc := range []struct {
		name   string
		mutate func(*ManagedJobLeafV2Policy)
	}{
		{"invalid-binding", func(p *ManagedJobLeafV2Policy) { p.Binding.Generation = 0 }},
		{"invalid-ref", func(p *ManagedJobLeafV2Policy) { p.Ref = "refs/heads/other" }},
		{"invalid-source", func(p *ManagedJobLeafV2Policy) { p.SHA256 = "not-a-digest" }},
		{"invalid-group", func(p *ManagedJobLeafV2Policy) { p.GroupID = 0 }},
		{"duplicate-slot-name", func(p *ManagedJobLeafV2Policy) { p.Slots["test"] = "Build" }},
		{"missing-label", func(p *ManagedJobLeafV2Policy) { p.BaseLabels = p.BaseLabels[:4] }},
		{"duplicate-label", func(p *ManagedJobLeafV2Policy) { p.BaseLabels[1] = "SELF-HOSTED" }},
		{"foreign-label", func(p *ManagedJobLeafV2Policy) { p.BaseLabels[3] = "arbitrary-lane" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := v2PolicyProjectionFixture()
			tc.mutate(&p)
			if _, digest, ok := freezeManagedJobLeafV2RoutePolicy(p); ok || digest != "" {
				t.Fatal("invalid fixture not refused by existing canonicalizer")
			}
			got, digest, err := freezeV2PolicyFixture(p)
			if !errors.Is(err, ErrQueuedDemandUncertain) || digest != "" || !reflect.DeepEqual(got, ManagedJobLeafV2Policy{}) {
				t.Fatal("invalid policy returned a nonzero projection or wrong refusal")
			}
		})
	}
}
