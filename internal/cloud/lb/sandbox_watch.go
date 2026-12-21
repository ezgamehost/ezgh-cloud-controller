package lb

import (
	"context"
	"maps"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Index by address across namespaces. A stale or manually written slice may
// have no Node name, no Pod reference and no readiness gate to wake the sync.
const endpointAddressIndex = "ezghcloud.com/endpoint-ipv4"

func endpointAddresses(obj client.Object) []string {
	s := obj.(*discoveryv1.EndpointSlice)
	if s.AddressType != discoveryv1.AddressTypeIPv4 {
		return nil
	}
	var ips []string
	for _, e := range s.Endpoints {
		ips = append(ips, e.Addresses...)
	}
	return ips
}

func (r *TargetsReconciler) servicesAt(ctx context.Context, ips ...string) []reconcile.Request {
	var out []reconcile.Request
	for _, ip := range ips {
		if ip == "" {
			continue
		}
		var sl discoveryv1.EndpointSliceList
		if err := r.Client.List(ctx, &sl, client.MatchingFields{endpointAddressIndex: ip}); err != nil {
			continue
		}
		for i := range sl.Items {
			out = append(out, SliceService(ctx, &sl.Items[i])...)
		}
	}
	return out
}

func (r *TargetsReconciler) podServices(ctx context.Context, obj client.Object) []reconcile.Request {
	out := PodGateServices(ctx, obj)
	if p := obj.(*corev1.Pod); sandboxPod(p) {
		out = append(out, r.servicesAt(ctx, podIPv4(p))...)
	}
	return out
}

func (r *TargetsReconciler) nodeServices(ctx context.Context, obj client.Object) []reconcile.Request {
	a := obj.GetAnnotations()
	return r.servicesAt(ctx, a[reservationKey+"node-ipv4"], a[reservationKey+"pod-ipv4"])
}

// A kubelet heartbeat alone cannot change eligibility.
func sandboxNodeChanged(old, n *corev1.Node) bool {
	return old.UID != n.UID || old.DeletionTimestamp.IsZero() != n.DeletionTimestamp.IsZero() ||
		nodeReady(old) != nodeReady(n) || !maps.Equal(old.Labels, n.Labels) || !maps.Equal(old.Annotations, n.Annotations) ||
		!equality.Semantic.DeepEqual(old.Spec, n.Spec)
}
