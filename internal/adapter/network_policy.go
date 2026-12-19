package adapter

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/portainer/d2k/internal/types"
)

const (
	isolationMemberLabel         = types.LabelPrefix + "/network-member"
	isolationPolicyLabel         = types.LabelPrefix + "/isolation-policy"
	isolationPolicyValue         = "v2"
	isolationPublishedAnnotation = types.LabelPrefix + "/published-network-ports"
	isolationBaselineName        = "d2k-isolation-v2-default-deny"
)

type isolationPort struct {
	Protocol corev1.Protocol `json:"protocol"`
	Port     int32           `json:"port"`
}

// parseIsolationCIDRs rejects unspecified/invalid ranges instead of producing
// a wildcard allow. Both Pod and Service ranges must be provided for every
// address family allowed to reach the outside.
func parseIsolationCIDRs(pods, services, extra string) ([]networkingv1.NetworkPolicyPeer, error) {
	parse := func(raw string) ([]netip.Prefix, error) {
		var result []netip.Prefix
		for _, item := range strings.Split(raw, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			p, err := netip.ParsePrefix(item)
			if err != nil || p.Bits() == 0 || p.Addr().Is4In6() {
				return nil, fmt.Errorf("invalid cluster isolation CIDR %q", item)
			}
			p = p.Masked()
			if !slices.Contains(result, p) {
				result = append(result, p)
			}
		}
		return result, nil
	}
	podRanges, err := parse(pods)
	if err != nil {
		return nil, err
	}
	serviceRanges, err := parse(services)
	if err != nil {
		return nil, err
	}
	extraRanges, err := parse(extra)
	if err != nil {
		return nil, err
	}
	if len(podRanges) == 0 || len(serviceRanges) == 0 {
		return nil, fmt.Errorf("network isolation requires explicit Pod and Service CIDRs")
	}
	var result []networkingv1.NetworkPolicyPeer
	for _, v4 := range []bool{true, false} {
		hasFamily := func(ranges []netip.Prefix) bool {
			return slices.ContainsFunc(ranges, func(p netip.Prefix) bool { return p.Addr().Is4() == v4 })
		}
		if hasFamily(podRanges) != hasFamily(serviceRanges) {
			return nil, fmt.Errorf("pod and Service CIDRs must cover the same address families")
		}
		if !hasFamily(podRanges) {
			continue
		}
		cidr := "::/0"
		if v4 {
			cidr = "0.0.0.0/0"
		}
		var except []string
		for _, ranges := range [][]netip.Prefix{podRanges, serviceRanges, extraRanges} {
			for _, p := range ranges {
				if p.Addr().Is4() == v4 && !slices.Contains(except, p.String()) {
					except = append(except, p.String())
				}
			}
		}
		slices.Sort(except)
		result = append(result, networkingv1.NetworkPolicyPeer{IPBlock: &networkingv1.IPBlock{CIDR: cidr, Except: except}})
	}
	return result, nil
}

func isolationNetworkCatalog(records []networkRecord, namespace string) (map[string]networkRecord, error) {
	catalog := map[string]networkRecord{
		"bridge":  {Name: "bridge", Driver: "bridge", Attachable: true},
		"none":    {Name: "none", Driver: "null"},
		"ingress": {Name: "ingress", Driver: "overlay"},
		namespace: {Name: namespace, Driver: "overlay", Attachable: true},
	}
	for _, r := range records {
		if reservedNetworkName(r.Name, namespace) {
			return nil, fmt.Errorf("network record %q conflicts with a reserved network", r.Name)
		}
		if r.Driver != "" && r.Driver != "bridge" && r.Driver != "overlay" {
			return nil, fmt.Errorf("network %q uses unsupported isolation driver %q", r.Name, r.Driver)
		}
		catalog[r.Name] = r
	}
	return catalog, nil
}

// resolveIsolationNetworks accepts Docker names or the existing deterministic
// Docker IDs and returns canonical names. A nil/default list and a deliberately
// empty list are distinct: an empty list is fully disconnected.
func resolveIsolationNetworks(catalog map[string]networkRecord, namespace string, refs []string, swarm bool) ([]string, error) {
	result := make([]string, 0, len(refs))
	for _, ref := range refs {
		name := ref
		if ref == "default" {
			name = "bridge"
		}
		r, found := catalog[name]
		if !found {
			for key, candidate := range catalog {
				if networkIDForName(key, namespace) == ref {
					name, r, found = key, candidate, true
					break
				}
			}
		}
		if !found {
			return nil, fmt.Errorf("network %q is unknown or unsupported in isolation mode", ref)
		}
		if !swarm && r.Driver == "overlay" && !r.Attachable {
			return nil, fmt.Errorf("network %q is not attachable", name)
		}
		if !slices.Contains(result, name) {
			result = append(result, name)
		}
	}
	if slices.Contains(result, "none") && len(result) != 1 {
		return nil, fmt.Errorf("network none cannot be combined with other networks")
	}
	slices.Sort(result)
	return result, nil
}

func strictIsolationMembership(d appsv1.Deployment) ([]string, error) {
	raw, ok := d.Annotations[types.AnnotationNetworks]
	if !ok {
		return nil, fmt.Errorf("workload %q lacks canonical network membership; migrate it first", d.Name)
	}
	var names []string
	if err := json.Unmarshal([]byte(raw), &names); err != nil || names == nil {
		return nil, fmt.Errorf("workload %q has malformed network membership", d.Name)
	}
	return names, nil
}

func isolationHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return fmt.Sprintf("%x", sum[:8])
}

func isolationNetworkPolicyName(namespace, name string) string {
	return "d2k-isolation-v2-net-" + isolationHash(networkIDForName(name, namespace))
}

func isolationPublishedPolicyName(token string) string {
	return "d2k-isolation-v2-pub-" + isolationHash(token)
}

func isolationSelector(tokens []string) metav1.LabelSelector {
	return metav1.LabelSelector{
		MatchLabels: map[string]string{types.LabelManagedBy: types.LabelManagedByValue},
		MatchExpressions: []metav1.LabelSelectorRequirement{{
			Key: isolationMemberLabel, Operator: metav1.LabelSelectorOpIn, Values: tokens,
		}},
	}
}

func isolationPolicy(namespace, name string, spec networkingv1.NetworkPolicySpec) *networkingv1.NetworkPolicy {
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: namespace,
			Labels: map[string]string{types.LabelManagedBy: types.LabelManagedByValue, isolationPolicyLabel: isolationPolicyValue},
		},
		Spec: spec,
	}
}

func isolationBaseline(namespace string) *networkingv1.NetworkPolicy {
	return isolationPolicy(namespace, isolationBaselineName, networkingv1.NetworkPolicySpec{
		PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{types.LabelManagedBy: types.LabelManagedByValue}},
		PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
	})
}

func isolationDNSRule() networkingv1.NetworkPolicyEgressRule {
	tcp, udp := corev1.ProtocolTCP, corev1.ProtocolUDP
	port := intstr.FromInt(53)
	return networkingv1.NetworkPolicyEgressRule{
		To: []networkingv1.NetworkPolicyPeer{{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "kube-system"}},
			PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"k8s-app": "kube-dns"}},
		}},
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &port}, {Protocol: &udp, Port: &port}},
	}
}

func isolationPorts(d appsv1.Deployment) ([]networkingv1.NetworkPolicyPort, error) {
	raw := d.Annotations[isolationPublishedAnnotation]
	if raw == "" {
		return nil, nil
	}
	var ports []isolationPort
	if err := json.Unmarshal([]byte(raw), &ports); err != nil || ports == nil {
		return nil, fmt.Errorf("workload %q has invalid published network ports", d.Name)
	}
	result := make([]networkingv1.NetworkPolicyPort, 0, len(ports))
	seen := map[isolationPort]bool{}
	for _, p := range ports {
		if p.Port < 1 || p.Port > 65535 || (p.Protocol != corev1.ProtocolTCP && p.Protocol != corev1.ProtocolUDP && p.Protocol != corev1.ProtocolSCTP) {
			return nil, fmt.Errorf("workload %q has invalid published port", d.Name)
		}
		if !seen[p] {
			proto, port := p.Protocol, intstr.FromInt32(p.Port)
			result = append(result, networkingv1.NetworkPolicyPort{Protocol: &proto, Port: &port})
			seen[p] = true
		}
	}
	return result, nil
}

// compileIsolationPolicies builds native Kubernetes policies from the one
// persistent network catalog and the Deployment membership annotations.
// The per-workload token does not change when membership changes, so
// docker network connect/disconnect need not roll or patch any live Pod.
// An unrelated/new same-name workload cannot inherit a retired token.
func compileIsolationPolicies(namespace string, records []networkRecord, deployments []appsv1.Deployment, world []networkingv1.NetworkPolicyPeer) (map[string]*networkingv1.NetworkPolicy, error) {
	if len(world) == 0 {
		return nil, fmt.Errorf("network isolation requires a nonempty external CIDR configuration")
	}
	catalog, err := isolationNetworkCatalog(records, namespace)
	if err != nil {
		return nil, err
	}
	desired := map[string]*networkingv1.NetworkPolicy{isolationBaselineName: isolationBaseline(namespace)}
	members := map[string][]string{}
	seen := map[string]bool{}
	for _, d := range deployments {
		if d.Labels[types.LabelManagedBy] != types.LabelManagedByValue {
			continue
		}
		token := d.Labels[isolationMemberLabel]
		if token == "" || len(validation.IsValidLabelValue(token)) != 0 || d.Spec.Template.Labels[isolationMemberLabel] != token || d.Spec.Template.Labels[types.LabelManagedBy] != types.LabelManagedByValue || seen[token] {
			return nil, fmt.Errorf("workload %q lacks a unique isolation identity", d.Name)
		}
		seen[token] = true
		// Foreground deletion can retain the Deployment while its Pods
		// terminate. Never restore revoked grants for that identity.
		if d.DeletionTimestamp != nil {
			continue
		}
		if d.Spec.Template.Spec.HostNetwork {
			return nil, fmt.Errorf("workload %q uses host networking", d.Name)
		}
		names, err := strictIsolationMembership(d)
		if err != nil {
			return nil, err
		}
		names, err = resolveIsolationNetworks(catalog, namespace, names, d.Labels[types.LabelSwarmManagedBy] == types.LabelSwarmManagedByValue)
		if err != nil {
			return nil, fmt.Errorf("workload %q: %w", d.Name, err)
		}
		for _, name := range names {
			if name != "none" {
				members[name] = append(members[name], token)
			}
		}
		ports, err := isolationPorts(d)
		if err != nil {
			return nil, err
		}
		if len(ports) > 0 && len(names) != 0 && !slices.Contains(names, "none") {
			name := isolationPublishedPolicyName(token)
			desired[name] = isolationPolicy(namespace, name, networkingv1.NetworkPolicySpec{
				PodSelector: isolationSelector([]string{token}),
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
				Ingress:     []networkingv1.NetworkPolicyIngressRule{{From: world, Ports: ports}},
			})
		}
	}
	for name, tokens := range members {
		slices.Sort(tokens)
		selector := isolationSelector(tokens)
		peer := networkingv1.NetworkPolicyPeer{PodSelector: &selector}
		egress := []networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{peer}}, isolationDNSRule()}
		if !catalog[name].Internal {
			egress = append(egress, networkingv1.NetworkPolicyEgressRule{To: world})
		}
		policyName := isolationNetworkPolicyName(namespace, name)
		desired[policyName] = isolationPolicy(namespace, policyName, networkingv1.NetworkPolicySpec{
			PodSelector: selector,
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Ingress:     []networkingv1.NetworkPolicyIngressRule{{From: []networkingv1.NetworkPolicyPeer{peer}}},
			Egress:      egress,
		})
	}
	return desired, nil
}
