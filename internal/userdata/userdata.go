// Package userdata builds the per-VM Talos machine config.
package userdata

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
)

const providerIDKey = "provider-id"

// Patch is PatchRaw with the result base64 encoded, as USER_DATA wants it.
func Patch(config []byte, providerID, token string) (string, error) {
	raw, err := PatchRaw(config, providerID, token)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

// PatchRaw sets machine.kubelet.extraArgs.provider-id in the v1alpha1
// document of a multi-document Talos config and returns the YAML. A
// non-empty token also becomes cluster.token; an empty one leaves it alone.
// Other documents are copied through unchanged.
func PatchRaw(config []byte, providerID, token string) ([]byte, error) {
	if providerID == "" {
		return nil, errors.New("userdata: empty provider id")
	}
	docs, err := splitDocs(config)
	if err != nil {
		return nil, err
	}
	patched := false
	for i, d := range docs {
		if d.sep {
			continue
		}
		var root yaml.Node
		if err := yaml.Unmarshal(d.body, &root); err != nil {
			return nil, fmt.Errorf("userdata: parse document %d: %w", i, err)
		}
		if !isV1Alpha1(&root) {
			continue
		}
		if patched {
			return nil, errors.New("userdata: more than one v1alpha1 document")
		}
		if err := setProviderID(root.Content[0], providerID); err != nil {
			return nil, err
		}
		if token != "" {
			if err := setClusterToken(root.Content[0], token); err != nil {
				return nil, err
			}
		}
		var buf bytes.Buffer
		enc := yaml.NewEncoder(&buf)
		enc.SetIndent(2)
		if err := enc.Encode(&root); err != nil {
			return nil, fmt.Errorf("userdata: encode: %w", err)
		}
		if err := enc.Close(); err != nil {
			return nil, fmt.Errorf("userdata: encode: %w", err)
		}
		docs[i].body = buf.Bytes()
		patched = true
	}
	if !patched {
		return nil, errors.New("userdata: no v1alpha1 document in worker config")
	}
	var out bytes.Buffer
	for _, d := range docs {
		out.Write(d.body)
	}
	return out.Bytes(), nil
}

type doc struct {
	body []byte
	sep  bool // a "---" separator line
}

// splitDocs cuts config into document bodies and separator lines, keeping
// every byte so that joining the parts gives the input back.
func splitDocs(b []byte) ([]doc, error) {
	var out []doc
	var cur []byte
	for len(b) > 0 {
		line := b
		if i := bytes.IndexByte(b, '\n'); i >= 0 {
			line = b[:i+1]
		}
		b = b[len(line):]
		sep, err := isSeparator(line)
		if err != nil {
			return nil, err
		}
		if sep {
			if len(cur) > 0 {
				out = append(out, doc{body: cur})
				cur = nil
			}
			out = append(out, doc{body: line, sep: true})
			continue
		}
		cur = append(cur, line...)
	}
	if len(cur) > 0 {
		out = append(out, doc{body: cur})
	}
	return out, nil
}

// isSeparator reports a YAML document start line: "---" at column 0 followed
// by the end of the line, blanks, or a comment. Content after the marker is
// valid YAML but would be dropped by the split, so it is an error.
func isSeparator(line []byte) (bool, error) {
	rest, ok := bytes.CutPrefix(line, []byte("---"))
	if !ok {
		return false, nil
	}
	if len(rest) > 0 && !bytes.ContainsRune([]byte(" \t\r\n"), rune(rest[0])) {
		return false, nil
	}
	rest = bytes.TrimLeft(rest, " \t")
	if len(rest) > 0 && rest[0] != '#' && rest[0] != '\r' && rest[0] != '\n' {
		return false, errors.New("userdata: content after '---' on the same line is not supported")
	}
	return true, nil
}

func isV1Alpha1(root *yaml.Node) bool {
	if root.Kind != yaml.DocumentNode || len(root.Content) != 1 {
		return false
	}
	v := mapGet(root.Content[0], "version")
	return v != nil && v.Value == "v1alpha1"
}

func mapGet(m *yaml.Node, key string) *yaml.Node {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

// childMap returns the mapping under key, creating it when absent.
func childMap(m *yaml.Node, key string) (*yaml.Node, error) {
	if c := mapGet(m, key); c != nil {
		if c.Kind == yaml.ScalarNode && c.Tag == "!!null" {
			*c = yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			return c, nil
		}
		if c.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("userdata: %q is not a mapping", key)
		}
		return c, nil
	}
	c := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	m.Content = append(m.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, c)
	return c, nil
}

// setScalar sets key to a string value under the mapping reached by path,
// creating the mappings and the key when absent.
func setScalar(top *yaml.Node, path []string, key, value string) error {
	if top.Kind != yaml.MappingNode {
		return errors.New("userdata: v1alpha1 document is not a mapping")
	}
	cur := top
	for _, k := range path {
		next, err := childMap(cur, k)
		if err != nil {
			return err
		}
		cur = next
	}
	val := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
	if old := mapGet(cur, key); old != nil {
		*old = *val
		return nil
	}
	cur.Content = append(cur.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, val)
	return nil
}

func setProviderID(top *yaml.Node, id string) error {
	return setScalar(top, []string{"machine", "kubelet", "extraArgs"}, providerIDKey, id)
}

func setClusterToken(top *yaml.Node, token string) error {
	return setScalar(top, []string{"cluster"}, "token", token)
}

// HasClusterToken reports whether the v1alpha1 document of config carries a
// non-empty cluster.token.
func HasClusterToken(config []byte) (bool, error) {
	docs, err := splitDocs(config)
	if err != nil {
		return false, err
	}
	for i, d := range docs {
		if d.sep {
			continue
		}
		var root yaml.Node
		if err := yaml.Unmarshal(d.body, &root); err != nil {
			return false, fmt.Errorf("userdata: parse document %d: %w", i, err)
		}
		if !isV1Alpha1(&root) {
			continue
		}
		t := mapGet(mapGet(root.Content[0], "cluster"), "token")
		return t != nil && t.Kind == yaml.ScalarNode && t.Tag != "!!null" &&
			strings.TrimSpace(t.Value) != "", nil
	}
	return false, nil
}
