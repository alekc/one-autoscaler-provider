package provider

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

type nodeLister struct{ nodes typedcorev1.NodeInterface }

// NewNodeLister reads VM ids from the provider ids of the cluster's Nodes.
func NewNodeLister(nodes typedcorev1.NodeInterface) NodeLister {
	return nodeLister{nodes: nodes}
}

// ProviderIDs lists every Node and returns the ids of those whose provider
// id is one://<id>.
func (l nodeLister) ProviderIDs(ctx context.Context) (map[int]bool, error) {
	list, err := l.nodes.List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	out := make(map[int]bool, len(list.Items))
	for i := range list.Items {
		if id, ok := parseProviderID(list.Items[i].Spec.ProviderID); ok {
			out[id] = true
		}
	}
	return out, nil
}
