package userdata

import (
	"encoding/base64"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const worker = `version: v1alpha1
debug: false
persist: true
machine:
    type: worker
    token: abcdef.0123456789abcdef
    ca:
        crt: LS0tLS1CRUdJTg==
        key: ""
    kubelet:
        image: ghcr.io/siderolabs/kubelet:v1.36.2
        extraArgs:
            rotate-server-certificates: "true"
        registerWithTaints:
            - key: example.com/pool
              value: pool-a
              effect: NoSchedule
    network: {}
cluster:
    id: Zm9v
    secret: YmFy
    controlPlane:
        endpoint: https://192.0.2.1:6443
---
apiVersion: v1alpha1
kind: HostnameConfig
auto: stable
`

func decode(t *testing.T, s string) string {
	t.Helper()
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestPatchSetsProviderID(t *testing.T) {
	out, err := Patch([]byte(worker), "one://4242", "")
	if err != nil {
		t.Fatal(err)
	}
	text := decode(t, out)
	docs := strings.SplitN(text, "\n---\n", 2)
	if len(docs) != 2 {
		t.Fatalf("want 2 documents, got:\n%s", text)
	}
	var cfg struct {
		Machine struct {
			Kubelet struct {
				ExtraArgs map[string]string `yaml:"extraArgs"`
			} `yaml:"kubelet"`
			Token string `yaml:"token"`
		} `yaml:"machine"`
	}
	if err := yaml.Unmarshal([]byte(docs[0]), &cfg); err != nil {
		t.Fatal(err)
	}
	args := cfg.Machine.Kubelet.ExtraArgs
	if args["provider-id"] != "one://4242" {
		t.Fatalf("provider-id = %q", args["provider-id"])
	}
	if args["rotate-server-certificates"] != "true" {
		t.Fatalf("existing extraArgs lost: %v", args)
	}
	if cfg.Machine.Token != "abcdef.0123456789abcdef" {
		t.Fatalf("token changed: %q", cfg.Machine.Token)
	}
	if !strings.Contains(docs[0], "registerWithTaints") {
		t.Fatal("registerWithTaints lost")
	}
}

func TestPatchLeavesOtherDocumentsByteIdentical(t *testing.T) {
	out, err := Patch([]byte(worker), "one://7", "")
	if err != nil {
		t.Fatal(err)
	}
	text := decode(t, out)
	tail := worker[strings.Index(worker, "---\n"):]
	if !strings.HasSuffix(text, tail) {
		t.Fatalf("second document changed:\n%s", text)
	}
}

func TestPatchOverwritesExistingProviderID(t *testing.T) {
	in := strings.Replace(worker, "rotate-server-certificates: \"true\"",
		"provider-id: one://1", 1)
	out, err := Patch([]byte(in), "one://9", "")
	if err != nil {
		t.Fatal(err)
	}
	text := decode(t, out)
	if strings.Contains(text, "one://1") || strings.Count(text, "provider-id") != 1 {
		t.Fatalf("old value kept:\n%s", text)
	}
}

func TestPatchCreatesMissingKubeletBlock(t *testing.T) {
	in := "version: v1alpha1\nmachine:\n  type: worker\n"
	out, err := Patch([]byte(in), "one://3", "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(decode(t, out), "provider-id: one://3") {
		t.Fatalf("not set:\n%s", decode(t, out))
	}
}

func TestPatchSeparatorForms(t *testing.T) {
	v1 := "version: v1alpha1\nmachine:\n  type: worker\n"
	other := "apiVersion: v1alpha1\nkind: HostnameConfig\nauto: stable\n"
	for name, sep := range map[string]string{
		"plain":           "---\n",
		"trailing blanks": "---  \t\n",
		"comment":         "--- # network\n",
		"crlf":            "---\r\n",
	} {
		for order, in := range map[string]string{
			"v1 first":    v1 + sep + other,
			"v1 second":   other + "\n" + sep + v1,
			"leading sep": sep + v1 + "---\n" + other,
		} {
			out, err := Patch([]byte(in), "one://5", "")
			if err != nil {
				t.Errorf("%s/%s: %v", name, order, err)
				continue
			}
			text := decode(t, out)
			if !strings.Contains(text, "provider-id: one://5") ||
				!strings.Contains(text, other) || !strings.Contains(text, sep) {
				t.Errorf("%s/%s: lost bytes or provider id:\n%s", name, order, text)
			}
		}
	}
}

func TestPatchNotSeparators(t *testing.T) {
	// Not separators ("---#x") or content a split would drop ("--- foo").
	for name, in := range map[string]string{
		"hash glued":     "version: v1alpha1\n---#x\n",
		"inline content": "version: v1alpha1\n--- foo: bar\nkind: X\n",
	} {
		if _, err := Patch([]byte(in), "one://1", ""); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}

func TestPatchNullMappings(t *testing.T) {
	for name, in := range map[string]string{
		"null extraArgs": "version: v1alpha1\nmachine:\n  kubelet:\n    extraArgs:\n",
		"null kubelet":   "version: v1alpha1\nmachine:\n  kubelet:\n",
		"null machine":   "version: v1alpha1\nmachine:\n",
		"tilde":          "version: v1alpha1\nmachine:\n  kubelet:\n    extraArgs: ~\n",
		"explicit null":  "version: v1alpha1\nmachine: null\n",
	} {
		out, err := Patch([]byte(in), "one://8", "")
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if !strings.Contains(decode(t, out), "provider-id: one://8") {
			t.Errorf("%s: not set:\n%s", name, decode(t, out))
		}
	}
}

func TestPatchErrors(t *testing.T) {
	cases := map[string]string{
		"no v1alpha1":    "apiVersion: v1alpha1\nkind: HostnameConfig\n",
		"bad yaml":       "version: v1alpha1\nmachine: [\n",
		"machine scalar": "version: v1alpha1\nmachine: x\n",
	}
	for name, in := range cases {
		if _, err := Patch([]byte(in), "one://1", ""); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
	if _, err := Patch([]byte(worker), "", ""); err == nil {
		t.Error("empty provider id: want error")
	}
}

// clusterToken decodes out and returns cluster.token of its v1alpha1 doc.
func clusterToken(t *testing.T, out string) string {
	t.Helper()
	var d struct {
		Cluster struct {
			Token string `yaml:"token"`
		} `yaml:"cluster"`
	}
	first, _, _ := strings.Cut(decode(t, out), "\n---\n")
	if err := yaml.Unmarshal([]byte(first), &d); err != nil {
		t.Fatal(err)
	}
	return d.Cluster.Token
}

func TestPatchSetsClusterToken(t *testing.T) {
	out, err := Patch([]byte(worker), "one://4", "abcdef.0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	if got := clusterToken(t, out); got != "abcdef.0123456789abcdef" {
		t.Fatalf("cluster.token = %q", got)
	}
	text := decode(t, out)
	if !strings.Contains(text, "provider-id: one://4") ||
		!strings.Contains(text, "token: abcdef.0123456789abcdef") ||
		!strings.Contains(text, "endpoint: https://192.0.2.1:6443") {
		t.Fatalf("patch lost a field:\n%s", text)
	}
}

func TestPatchLeavesClusterTokenWhenEmpty(t *testing.T) {
	in := strings.Replace(worker, "    id: Zm9v\n", "    id: Zm9v\n    token: keep01.0123456789abcdef\n", 1)
	out, err := Patch([]byte(in), "one://4", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := clusterToken(t, out); got != "keep01.0123456789abcdef" {
		t.Fatalf("cluster.token = %q, want it untouched", got)
	}
}

func TestPatchCreatesMissingClusterMap(t *testing.T) {
	in := "version: v1alpha1\nmachine:\n  type: worker\n"
	out, err := Patch([]byte(in), "one://3", "abcdef.0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	if got := clusterToken(t, out); got != "abcdef.0123456789abcdef" {
		t.Fatalf("cluster.token = %q", got)
	}
	bad := "version: v1alpha1\nmachine:\n  type: worker\ncluster: nope\n"
	if _, err := Patch([]byte(bad), "one://3", "abcdef.0123456789abcdef"); err == nil {
		t.Fatal("a non-mapping cluster must be refused")
	}
}

func TestHasClusterToken(t *testing.T) {
	for name, tc := range map[string]struct {
		in   string
		want bool
	}{
		"set":          {"version: v1alpha1\ncluster:\n  token: a.b\n", true},
		"machine only": {worker, false},
		"missing":      {"version: v1alpha1\nmachine:\n  type: worker\n", false},
		"empty":        {"version: v1alpha1\ncluster:\n  token: \"\"\n", false},
		"null":         {"version: v1alpha1\ncluster:\n  token:\n", false},
		"tilde":        {"version: v1alpha1\ncluster:\n  token: ~\n", false},
		"Null":         {"version: v1alpha1\ncluster:\n  token: Null\n", false},
		"NULL":         {"version: v1alpha1\ncluster:\n  token: NULL\n", false},
		"null word":    {"version: v1alpha1\ncluster:\n  token: null\n", false},
		"blank":        {"version: v1alpha1\ncluster:\n  token: \"  \"\n", false},
		"no cluster":   {"version: v1alpha1\ncluster:\n", false},
		"other doc":    {"apiVersion: v1alpha1\nkind: X\n---\nversion: v1alpha1\ncluster:\n  token: a.b\n", true},
	} {
		got, err := HasClusterToken([]byte(tc.in))
		if err != nil || got != tc.want {
			t.Errorf("%s: got %v, %v want %v", name, got, err, tc.want)
		}
	}
	if _, err := HasClusterToken([]byte("a: [\n")); err == nil {
		t.Error("invalid yaml must error")
	}
}

func TestPatchRawIsThePlainYAMLBehindPatch(t *testing.T) {
	raw, err := PatchRaw([]byte(worker), "one://7", "abcdef.0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	enc, err := Patch([]byte(worker), "one://7", "abcdef.0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	if decode(t, enc) != string(raw) {
		t.Fatal("Patch is not the base64 of PatchRaw")
	}
	if !strings.HasPrefix(string(raw), "version: v1alpha1\n") ||
		!strings.Contains(string(raw), "provider-id: one://7") {
		t.Fatalf("raw output is not the YAML config:\n%s", raw)
	}
	if _, err := PatchRaw([]byte(worker), "", ""); err == nil {
		t.Fatal("an empty provider id must fail")
	}
}
