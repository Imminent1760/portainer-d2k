package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
)

const namespacePolicyName = "d2k-namespace-network-annotations"

// ValidateNamespaceAdmission checks the actual serving identity and installed
// policy, without persisting any changes. A successful authorization check or
// the existence of a policy object alone cannot establish that it is enforced.
func (a *KubernetesDockerAdapter) ValidateNamespaceAdmission(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	ns, err := a.client.CoreV1().Namespaces().Get(ctx, a.namespace, metav1.GetOptions{})
	if err != nil {
		return err
	}
	// Use a real network record key and a valid value for the allow probe.
	// Make it a change even if the reserved test name is already in use.
	name := "d2k-admission-preflight"
	key := networkAnnotation(name)
	value := `{"name":"d2k-admission-preflight","driver":"bridge"}`
	if ns.Annotations[key] == value {
		value = `{"name":"d2k-admission-preflight","driver":"overlay"}`
	}
	probe := func(field, key, value string) error {
		metadata := map[string]any{field: map[string]string{key: value}}
		body, err := json.Marshal(map[string]any{"metadata": metadata})
		if err != nil {
			return err
		}
		_, err = a.client.CoreV1().Namespaces().Patch(ctx, a.namespace, k8stypes.MergePatchType, body, metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}})
		return err
	}
	if err := probe("annotations", key, value); err != nil {
		return fmt.Errorf("namespace network annotation dry-run must be allowed: %w", err)
	}

	for _, field := range []string{"annotations", "labels"} {
		key := "d2k.portainer.io/admission-preflight"
		value := "probe"
		if ns.Annotations[key] == value || ns.Labels[key] == value {
			value = "probe-alternate"
		}
		err := probe(field, key, value)
		if err == nil {
			return fmt.Errorf("namespace %s change was allowed without the required admission restriction", field)
		}
		if (!apierrors.IsInvalid(err) && !apierrors.IsForbidden(err)) || !strings.Contains(err.Error(), namespacePolicyName) {
			return fmt.Errorf("namespace %s dry-run did not demonstrate denial by %s: %w", field, namespacePolicyName, err)
		}
	}
	return nil
}
