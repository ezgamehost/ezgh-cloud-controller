package lb

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ezgamehost/ezgh-cloud-controller/internal/cloud/config"
	cloudevents "github.com/ezgamehost/ezgh-cloud-controller/internal/cloud/events"
	"github.com/ezgamehost/ezgh-cloud-controller/internal/cloud/run"
	"github.com/ezgamehost/ezgh-cloud-controller/internal/ezghclient"
	"github.com/ezgamehost/ezgh-cloud-controller/internal/ezghclient/apiclient"
	"github.com/ezgamehost/ezgh-cloud-controller/internal/ezghclient/lbapi"
)

// gatePoll is how often a Service's targets are read while one of its targeted pods' gates is
// unset; drainWait is how long a group at its target limit is left before trying again.
const (
	gatePoll  = 5 * time.Second
	drainWait = 30 * time.Second
)

// Target is a pod address and port in a target group. The zero Sandbox
// identifies an ordinary endpoint. Reserved addresses always carry a lease.
type Target struct {
	Address string
	Port    int
	Sandbox lbapi.SandboxTarget
}

func (t Target) matches(have lbapi.KubernetesTarget) bool {
	if t.Address != have.PrivateIPv4 || t.Port != ptrInt(have.Port) {
		return false
	}
	if t.Sandbox == (lbapi.SandboxTarget{}) {
		return have.Sandbox == nil
	}
	return have.Sandbox != nil && *have.Sandbox == t.Sandbox
}

// Backend is a target group fed from one of a Service's ports.
type Backend struct {
	Group string // tgp_
	Port  string // the Service port's name, as EndpointSlices name it ("" when unnamed)
	// Owner is the ezgh:kubernetes-service tag the group must carry (it came from a state
	// annotation, which anyone editing the object can write).
	Owner string
}

// BackendSource names the target groups one kind of load-balancing object feeds from svc.
type BackendSource func(ctx context.Context, r client.Reader, svc *corev1.Service) ([]Backend, error)

// Backends are every source (L4 Services here; L7 adds Ingress and Gateway): the targets
// controller, the gates and the webhook ask them all.
type Backends []BackendSource

// For is every target group fed from svc.
func (b Backends) For(ctx context.Context, r client.Reader, svc *corev1.Service) ([]Backend, error) {
	var out []Backend
	for _, src := range b {
		got, err := src(ctx, r, svc)
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
	}
	return out, nil
}

// ServiceBackends are an L4 Service's own groups, from its state annotation.
func ServiceBackends(_ context.Context, _ client.Reader, svc *corev1.Service) ([]Backend, error) {
	if !Handled(svc) || svc.DeletionTimestamp != nil {
		return nil, nil
	}
	st, err := ReadState(svc.Annotations)
	if err != nil {
		return nil, err
	}
	if st.LoadBalancer == "" { // a failed create leaves groups but nothing to gate on
		return nil, nil
	}
	var out []Backend
	for _, p := range svc.Spec.Ports {
		if id := st.Groups[GroupKey(svc, p)]; id != "" {
			out = append(out, Backend{Group: id, Port: p.Name, Owner: svc.Namespace + "/" + svc.Name})
		}
	}
	return out, nil
}

// Targets are the IPv4 endpoints of slices on the port named portName, sorted, at most MaxTargets,
// and how many more there were.
func Targets(eps []discoveryv1.EndpointSlice, portName string, pods map[string]*corev1.Pod) (want []Target, overflow int) {
	want = eligible(eps, portName, pods, nil)
	if len(want) > MaxTargets {
		return want[:MaxTargets], len(want) - MaxTargets
	}
	return want, 0
}

// eligible is every IPv4 endpoint that should be a target, sorted. An endpoint is a target when it's ready, or when only readiness
// gates of ours hold its pod back (else a gated pod could never become healthy). Terminating
// endpoints are left out, so they're deregistered at once and drain for the group's delay.
func eligible(eps []discoveryv1.EndpointSlice, portName string, pods map[string]*corev1.Pod, reserved sandboxTargets) (want []Target) {
	seen := map[Target]bool{}
	for _, s := range eps {
		if s.AddressType != discoveryv1.AddressTypeIPv4 {
			continue
		}
		port := 0
		for _, p := range s.Ports {
			if ptrString(p.Name) == portName && p.Port != nil {
				port = int(*p.Port)
			}
		}
		if port == 0 {
			continue
		}
		for _, e := range s.Endpoints {
			if len(e.Addresses) == 0 || e.Conditions.Terminating != nil && *e.Conditions.Terminating {
				continue
			}
			t := Target{Address: e.Addresses[0], Port: port}
			if binding, leased := reserved[t.Address]; leased {
				if binding == nil || !binding.accepts(&s, &e, portName, port) {
					continue
				}
				t.Sandbox = binding.generation
			} else if sandboxEndpoint(&e, pods) || e.Conditions.Ready != nil && !*e.Conditions.Ready && !onlyOurGates(e.TargetRef, pods) {
				continue
			}
			seen[t] = true
		}
	}
	for t := range seen {
		want = append(want, t)
	}
	slices.SortFunc(want, func(a, b Target) int {
		x, _ := netip.ParseAddr(a.Address)
		y, _ := netip.ParseAddr(b.Address)
		return cmp.Or(x.Compare(y), cmp.Compare(a.Port, b.Port))
	})
	return want
}

// onlyOurGates reports whether the endpoint's pod is running with its containers ready and every
// readiness gate but ours True.
func onlyOurGates(ref *corev1.ObjectReference, pods map[string]*corev1.Pod) bool {
	if ref == nil || ref.Kind != "Pod" || pods[ref.Name] == nil {
		return false
	}
	pod := pods[ref.Name]
	return readyExceptLBGates(pod)
}

func readyExceptLBGates(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil || conditionStatus(pod, corev1.ContainersReady) != corev1.ConditionTrue {
		return false
	}
	for _, g := range pod.Spec.ReadinessGates {
		if !strings.HasPrefix(string(g.ConditionType), GatePrefix) && conditionStatus(pod, g.ConditionType) != corev1.ConditionTrue {
			return false
		}
	}
	return true
}

// A refusal to register one generation leaves its gate closed. Report the
// original status after other targets, groups and gates have reconciled.
type leaseRefusal struct{ error }

func (e *leaseRefusal) Unwrap() error { return e.error }

// SyncTargets makes group's targets want: it lists them, registers the missing ones (one call
// each, privateIpv4 and port: D13), and deregisters the rest. It returns the group's targets as
// they are now, for the gates. Draining targets still count toward lb-api's 500 per group, so a
// rollout at the cap can get 409 target_limit until they drain.
func SyncTargets(ctx context.Context, c *ezghclient.Clients, cfg config.Config, group string, want []Target) ([]lbapi.KubernetesTarget, error) {
	have, err := all(func(cursor string) (apiclient.Page[lbapi.KubernetesTarget], error) {
		return c.LB.ListKubernetesTargets(ctx, cfg.Org, cfg.Project, group, pageSize, cursor)
	})
	if err != nil {
		return nil, err
	}
	type addressPort struct {
		address string
		port    int
	}
	wanted := map[addressPort]Target{}
	for _, t := range want {
		wanted[addressPort{t.Address, t.Port}] = t
	}
	var out []lbapi.KubernetesTarget
	occupied := map[addressPort]bool{}
	for _, t := range have {
		k := addressPort{t.PrivateIPv4, ptrInt(t.Port)}
		// An old generation has to drain before the address can register
		// again. Never count its health, even if the IP and port match.
		occupied[k] = true
		if t.State == "draining" {
			continue
		}
		if w, ok := wanted[k]; ok && w.matches(t) {
			out = append(out, t)
			continue
		}
		if _, err := c.LB.DeregisterTarget(ctx, cfg.Org, cfg.Project, group, t.ID); err != nil {
			if err := deleted(ctx, c, cfg, err); err != nil {
				return out, err
			}
		}
	}
	var leaseErr error
	for _, t := range want {
		if occupied[addressPort{t.Address, t.Port}] {
			continue
		}
		var generation *lbapi.SandboxTarget
		if t.Sandbox != (lbapi.SandboxTarget{}) {
			generation = &t.Sandbox
		}
		made, err := c.LB.RegisterKubernetesTarget(ctx, cfg.Org, cfg.Project, group, t.Address, t.Port, generation)
		if ezghclient.Code(err) == "target_already_registered" {
			continue
		}
		// This includes a disabled lease API rejecting the Sandbox field.
		// Never retry by address alone. Throttling and group capacity are
		// shared constraints, not per-generation refusals.
		if e, ok := apiclient.AsError(err); ok && generation != nil && e.Status >= 400 && e.Status < 500 && e.Status != 408 && e.Status != 429 && e.Code != "target_limit" {
			leaseErr = &leaseRefusal{err}
			continue
		}
		if err != nil {
			return out, err
		}
		if !t.matches(*made) || made.TargetGroup != group {
			return out, fmt.Errorf("lb-api returned a different target or Sandbox generation for group %s", group)
		}
		out = append(out, *made)
	}
	return out, leaseErr
}

// TargetsReconciler keeps the targets of every group fed from a Service, and its pods' gates.
type TargetsReconciler struct {
	Client    client.Client
	APIReader client.Reader
	Clients   *ezghclient.Clients
	Config    func() (config.Config, error)
	Recorder  events.EventRecorder
	Backends  Backends
	noted     notes
}

// ours verifies both ownership tags before touching a group's targets.
func (r *TargetsReconciler) ours(ctx context.Context, cfg config.Config, b Backend) (bool, error) {
	tg, err := r.Clients.LB.GetTargetGroup(ctx, cfg.Org, cfg.Project, b.Group)
	if err != nil {
		if ezghclient.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	want := Tags(cfg, b.Owner)
	for k, v := range want {
		if tg.Tags[k] != v {
			return false, nil
		}
	}
	return true, nil
}

// Reconcile syncs one Service's targets, then its pods' gates.
func (r *TargetsReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var svc corev1.Service
	var backends []Backend
	err := r.Client.Get(ctx, req.NamespacedName, &svc)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return reconcile.Result{}, err
	default:
		if backends, err = r.Backends.For(ctx, r.Client, &svc); err != nil {
			return reconcile.Result{}, err
		}
	}
	limitNote, ipv6Note := req.String()+"/limit", req.String()+"/ipv6"
	if len(backends) == 0 {
		r.noted.Delete(limitNote)
		r.noted.Delete(ipv6Note)
	}
	pods, err := r.pods(ctx, req.Namespace)
	if err != nil {
		return reconcile.Result{}, err
	}
	health := map[string]map[gateTarget]string{}
	capped := map[gateTarget]bool{}
	var reserved sandboxTargets
	var leaseErr error
	var res reconcile.Result
	if len(backends) > 0 {
		cfg, err := r.Config()
		if err != nil {
			return reconcile.Result{}, err
		}
		var sl discoveryv1.EndpointSliceList
		if err := r.Client.List(ctx, &sl, client.InNamespace(req.Namespace), client.MatchingLabels{discoveryv1.LabelServiceName: req.Name}); err != nil {
			return reconcile.Result{}, err
		}
		byName := map[string]*corev1.Pod{}
		for i := range pods {
			byName[pods[i].Name] = &pods[i]
		}
		overflow, limited := 0, false
		// A group that isn't the cluster's and its owner's (a forged state) is left alone, and
		// doesn't hold gates either.
		var checked []Backend
		for _, b := range backends {
			ok, err := r.ours(ctx, cfg, b)
			if err != nil {
				return run.Fail(r.Recorder, &svc, err)
			}
			if ok {
				checked = append(checked, b)
			} else if r.noted.changed(req.String()+"/forged/"+b.Group, "forged") {
				WarnForged(r.Recorder, &svc, []string{"target group " + b.Group + " (fed from this Service)"})
			}
		}
		backends = checked
		if len(backends) > 0 {
			reserved, err = r.sandboxTargets(ctx, &svc, cfg.Region)
			if err != nil {
				return reconcile.Result{}, err
			}
			reserved.fenceUnbound(pods)
		}
		for _, b := range backends {
			ready := eligible(sl.Items, b.Port, byName, reserved)
			want := ready[:min(len(ready), MaxTargets)]
			for _, t := range ready[len(want):] {
				capped[gateTarget{t.Address, t.Sandbox}] = true
			}
			overflow = max(overflow, len(ready)-len(want))
			got, err := SyncTargets(ctx, r.Clients, cfg, b.Group, want)
			if ezghclient.Code(err) == "target_limit" {
				limited, res.RequeueAfter = true, drainWait
			} else if _, refused := errors.AsType[*leaseRefusal](err); refused {
				// Report after reconciling the remaining groups and gates.
				leaseErr = err
			} else if err != nil {
				return run.Fail(r.Recorder, &svc, err)
			} else if len(got) < len(want) {
				// An old generation may still be draining, or registration
				// raced a concurrent write. Re-list even for ungated Pods.
				res.RequeueAfter = gatePoll
			}
			health[b.Group] = map[gateTarget]string{}
			for _, t := range got {
				key := gateTarget{t.PrivateIPv4, ptr.Deref(t.Sandbox, lbapi.SandboxTarget{})}
				health[b.Group][key] = t.State
			}
		}
		msg := ""
		if overflow > 0 {
			msg = fmt.Sprintf("%d endpoints aren't load-balanced: a target group holds at most %d targets", overflow, MaxTargets)
		} else if limited {
			msg = fmt.Sprintf("A target group is at its %d targets (draining ones count until they go); the rest register once they drain", MaxTargets)
		}
		if r.noted.changed(limitNote, msg) {
			cloudevents.Warn(r.Recorder, &svc, cloudevents.TargetLimit, "%s", msg)
		}
		msg = ""
		if !slices.Contains(svc.Spec.IPFamilies, corev1.IPv4Protocol) {
			msg = "EZGH load balancers take IPv4 targets only; this Service's endpoints are IPv6 targets, so none are registered"
		}
		if r.noted.changed(ipv6Note, msg) {
			cloudevents.Warn(r.Recorder, &svc, cloudevents.UnsupportedProtocol, "%s", msg)
		}
	}
	pending, err := r.gates(ctx, req.Name, pods, backends, health, capped, reserved)
	if err != nil {
		return reconcile.Result{}, err
	}
	if leaseErr != nil {
		return run.Fail(r.Recorder, &svc, leaseErr)
	}
	if pending && (res.RequeueAfter == 0 || gatePoll < res.RequeueAfter) {
		res.RequeueAfter = gatePoll
	}
	return res, nil
}

func (r *TargetsReconciler) pods(ctx context.Context, ns string) ([]corev1.Pod, error) {
	var pl corev1.PodList
	err := r.Client.List(ctx, &pl, client.InNamespace(ns))
	return pl.Items, err
}

// SliceService maps an EndpointSlice to its Service.
func SliceService(_ context.Context, obj client.Object) []reconcile.Request {
	name := obj.GetLabels()[discoveryv1.LabelServiceName]
	if name == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name}}}
}

// PodGateServices maps a pod to the Services whose gates it carries unset.
func PodGateServices(_ context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}
	var out []reconcile.Request
	for _, g := range pod.Spec.ReadinessGates {
		if name, ok := strings.CutPrefix(string(g.ConditionType), GatePrefix); ok && conditionStatus(pod, g.ConditionType) != corev1.ConditionTrue {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: pod.Namespace, Name: name}})
		}
	}
	return out
}

func ptrString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func ptrInt(n *int) int {
	if n == nil {
		return 0
	}
	return *n
}
