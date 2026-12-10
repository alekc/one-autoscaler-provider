package provider

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// fixedLabels are set on every template node; no flag may take their keys.
var fixedLabels = map[string]string{
	"kubernetes.io/os":   "linux",
	"kubernetes.io/arch": "amd64",
}

// templateNode builds the Node cluster-autoscaler simulates scale-up with.
func (c *Config) templateNode() (*corev1.Node, error) {
	cpu, err := resource.ParseQuantity(c.NodeCPU)
	if err != nil {
		return nil, fmt.Errorf("node cpu: %w", err)
	}
	mem, err := resource.ParseQuantity(c.NodeMemory)
	if err != nil {
		return nil, fmt.Errorf("node memory: %w", err)
	}
	res := corev1.ResourceList{
		corev1.ResourceCPU:    cpu,
		corev1.ResourceMemory: mem,
		corev1.ResourcePods:   *resource.NewQuantity(int64(c.NodePods), resource.DecimalSI),
	}
	labels := map[string]string{c.PoolLabel: c.Pool}
	for k, v := range fixedLabels {
		labels[k] = v
	}
	for k, v := range c.ExtraLabels {
		labels[k] = v
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: c.Prefix + "template", Labels: labels},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{{
			Key: c.PoolLabel, Value: c.Pool, Effect: c.poolTaintEffect(),
		}}},
		Status: corev1.NodeStatus{
			Capacity:    res.DeepCopy(),
			Allocatable: res.DeepCopy(),
			Conditions: []corev1.NodeCondition{{
				Type: corev1.NodeReady, Status: corev1.ConditionTrue,
			}},
		},
	}, nil
}

// poolTaintEffect is the configured pool taint effect, NoSchedule when unset.
func (c *Config) poolTaintEffect() corev1.TaintEffect {
	if c.PoolTaintEffect == "" {
		return corev1.TaintEffectNoSchedule
	}
	return corev1.TaintEffect(c.PoolTaintEffect)
}
