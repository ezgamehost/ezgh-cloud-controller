package lb

import (
	"context"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/endpointslice"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ezgamehost/ezgh-cloud-controller/internal/cloud/ccm"
	"github.com/ezgamehost/ezgh-cloud-controller/internal/ezghclient/lbapi"
)

const reservationKey = "kubernetes.ezghcloud.com/sandbox-"

// sandboxTargets is a single reconcile's view of the protected Node reservations.
// A nil entry fences an address without allowing an endpoint (including every
// Node address). No EndpointSlice, Pod status or readiness gate grants a lease.
type sandboxTargets map[string]*sandboxBackend

type sandboxBackend struct {
	service    *corev1.Service
	pod        *corev1.Pod
	generation lbapi.SandboxTarget
}

func (r *TargetsReconciler) sandboxTargets(ctx context.Context, svc *corev1.Service, region string) (sandboxTargets, error) {
	// The admission guard reserves the label, annotations and provider ID for
	// k8sagent. Read through the API server, including for already-ready slices.
	var nodes corev1.NodeList
	if err := r.APIReader.List(ctx, &nodes, client.HasLabels{ccm.SandboxLabel}); err != nil {
		return nil, err
	}
	reserved := sandboxTargets{}
	candidates := map[string]*corev1.Node{}
	for i := range nodes.Items {
		n := &nodes.Items[i]
		nodeIP, podIP := n.Annotations[reservationKey+"node-ipv4"], n.Annotations[reservationKey+"pod-ipv4"]
		if nodeIP != "" {
			reserved[nodeIP] = nil
			delete(candidates, nodeIP)
		}
		if podIP == "" {
			continue
		}
		_, ambiguous := reserved[podIP]
		reserved[podIP] = nil
		if ambiguous {
			delete(candidates, podIP)
			continue
		}
		if n.Annotations[reservationKey+"namespace"] == svc.Namespace && n.DeletionTimestamp == nil && nodeReady(n) {
			candidates[podIP] = n
		}
	}
	if len(candidates) == 0 || len(svc.Spec.Selector) == 0 {
		return reserved, nil
	}

	var live corev1.Service
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(svc), &live); err != nil {
		return nil, err
	}
	if live.UID == "" || live.UID != svc.UID || live.DeletionTimestamp != nil || len(live.Spec.Selector) == 0 {
		return reserved, nil
	}
	var pods corev1.PodList
	if err := r.APIReader.List(ctx, &pods, client.InNamespace(svc.Namespace), client.MatchingLabels(live.Spec.Selector)); err != nil {
		return nil, err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		n := candidates[p.Status.PodIP]
		if n == nil {
			continue
		}
		b, err := ccm.SandboxReservation(n, region)
		if err != nil || b == nil || !boundPod(p, n, b) {
			continue
		}
		reserved[b.PodIPv4] = &sandboxBackend{
			service: &live, pod: p,
			generation: lbapi.SandboxTarget{SandboxID: b.SandboxID, PodUID: string(b.PodUID), Attempt: b.Attempt},
		}
	}
	return reserved, nil
}

func nodeReady(n *corev1.Node) bool {
	return slices.ContainsFunc(n.Status.Conditions, func(c corev1.NodeCondition) bool {
		return c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue
	})
}

func boundPod(p *corev1.Pod, n *corev1.Node, b *ccm.SandboxBinding) bool {
	a := p.Annotations
	return p.Namespace == b.Namespace && p.Name == b.PodName && p.UID == b.PodUID &&
		p.Spec.SchedulerName == ccm.SandboxScheduler && p.Spec.NodeSelector[ccm.SandboxLabel] == "true" &&
		p.Spec.NodeName == n.Name && a[reservationKey+"node-uid"] == string(n.UID) &&
		a[reservationKey+"id"] == b.SandboxID && a[ccm.SandboxProfileAnnotation] == b.Profile &&
		a[reservationKey+"attempt"] == n.Annotations[reservationKey+"attempt"] &&
		a[reservationKey+"terminal"] == "" && a[reservationKey+"close-deadline"] == "" &&
		p.DeletionTimestamp == nil && p.Status.Phase == corev1.PodRunning &&
		!p.Spec.HostNetwork && (p.Status.HostIP == "" || p.Status.HostIP == b.NodeIPv4) &&
		!slices.ContainsFunc(p.Status.HostIPs, func(ip corev1.HostIP) bool { return ip.IP != b.NodeIPv4 && ip.IP != b.NodeIPv6 }) &&
		p.Status.PodIP == b.PodIPv4 && len(p.Status.PodIPs) == 2 &&
		p.Status.PodIPs[0].IP == b.PodIPv4 && p.Status.PodIPs[1].IP == b.PodIPv6
}

func (b *sandboxBackend) accepts(s *discoveryv1.EndpointSlice, e *discoveryv1.Endpoint, portName string, port int) bool {
	svc, p := b.service, b.pod
	owner, ref := metav1.GetControllerOf(s), e.TargetRef
	if owner == nil || owner.APIVersion != "v1" || owner.Kind != "Service" || owner.Name != svc.Name || owner.UID != svc.UID ||
		s.Namespace != svc.Namespace || len(e.Addresses) != 1 || ptrString(e.NodeName) != p.Spec.NodeName ||
		ref == nil || ref.Kind != "Pod" || ref.APIVersion != "" && ref.APIVersion != "v1" || ref.Namespace != p.Namespace || ref.Name != p.Name || ref.UID != p.UID {
		return false
	}
	// A writable slice cannot select another port on the reserved Pod. Match
	// Kubernetes' named-port resolution, including native sidecars.
	i := slices.IndexFunc(svc.Spec.Ports, func(sp corev1.ServicePort) bool { return sp.Name == portName })
	if i < 0 {
		return false
	}
	expected, err := endpointslice.FindPort(p, &svc.Spec.Ports[i])
	if err != nil || port != expected {
		return false
	}
	if e.Conditions.Ready != nil && *e.Conditions.Ready && (svc.Spec.PublishNotReadyAddresses || conditionStatus(p, corev1.PodReady) == corev1.ConditionTrue) {
		return true
	}
	gate := corev1.PodConditionType(GateType(svc.Name))
	// Keep the target through propagation of a newly satisfied gate to the
	// kubelet's PodReady condition and the EndpointSlice controller.
	return hasGate(p, gate) && readyExceptLBGates(p)
}

// A missing or incomplete reservation must never downgrade a marked Pod or
// endpoint to an ordinary IP registration. lb-api also fences the addresses
// before Node creation and after withdrawal, independent of informer order.
func sandboxPod(p *corev1.Pod) bool {
	if p == nil {
		return false
	}
	_, selected := p.Spec.NodeSelector[ccm.SandboxLabel]
	return selected || p.Spec.SchedulerName == ccm.SandboxScheduler || strings.HasPrefix(p.Spec.NodeName, ccm.SandboxNodePrefix) ||
		p.Annotations[ccm.SandboxProfileAnnotation] != "" || p.Annotations[reservationKey+"id"] != ""
}

func sandboxEndpoint(e *discoveryv1.Endpoint, pods map[string]*corev1.Pod) bool {
	return strings.HasPrefix(ptrString(e.NodeName), ccm.SandboxNodePrefix) || e.TargetRef != nil && sandboxPod(pods[e.TargetRef.Name])
}

// A running Pod can outlive its Node. Its observed addresses may exclude
// unqualified targets, but never authorize a target or override a live lease.
// A completed Pod's retained status cannot veto later ordinary reuse.
func (s sandboxTargets) fenceUnbound(pods []corev1.Pod) {
	for i := range pods {
		p := &pods[i]
		if !sandboxPod(p) || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, ip := range []string{podIPv4(p), p.Status.HostIP} {
			if _, known := s[ip]; ip != "" && !known {
				s[ip] = nil
			}
		}
	}
}

// Health and cap decisions follow a specific Pod generation across every
// target group. A stale Pod or an alias of a leased address has no gate key.
type gateTarget struct {
	ip      string
	sandbox lbapi.SandboxTarget
}

func (s sandboxTargets) gateTarget(p *corev1.Pod) (gateTarget, bool) {
	t := gateTarget{ip: podIPv4(p)}
	if b, leased := s[t.ip]; leased {
		if b == nil || p.UID != b.pod.UID || p.ResourceVersion != b.pod.ResourceVersion {
			return gateTarget{}, false
		}
		t.sandbox = b.generation
		return t, true
	}
	return t, !sandboxPod(p)
}
