package lb

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ezgamehost/ezgh-cloud-controller/internal/cloud/ccm"
	"github.com/ezgamehost/ezgh-cloud-controller/internal/cloud/config"
	"github.com/ezgamehost/ezgh-cloud-controller/internal/ezghclient"
	"github.com/ezgamehost/ezgh-cloud-controller/internal/ezghclient/lbapi"
)

const (
	leaseKey      = "kubernetes.ezghcloud.com/sandbox-"
	sandboxID     = "sbx_aaaaaaaaaaaa"
	sandboxPodUID = "0193c111-bb88-7000-9aaa-777777777777"
)

type reservation struct {
	service *corev1.Service
	node    *corev1.Node
	pod     *corev1.Pod
	slice   *discoveryv1.EndpointSlice
}

func reservedBackend() reservation {
	svc := service([]corev1.ServicePort{tcpPort("http", 80, intstr.FromString("server"))}, nil)
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-aaaaaaaaaaaa", UID: "0193c111-bb88-7000-9aaa-888888888888",
			Labels: map[string]string{ccm.SandboxLabel: "true"},
			Annotations: map[string]string{
				leaseKey + "profile": "ksp_bbbbbbbbbbbb", leaseKey + "namespace": "shop", leaseKey + "pod-name": "app", leaseKey + "pod-uid": sandboxPodUID,
				leaseKey + "attempt": "3", leaseKey + "node-ipv4": "10.0.0.2", leaseKey + "pod-ipv4": "10.0.0.3",
				leaseKey + "node-ipv6": "fd00::2", leaseKey + "pod-ipv6": "fd00::3",
			}},
		Spec: corev1.NodeSpec{ProviderID: "ezgh-sandbox://us-west-1/" + sandboxID, Unschedulable: true,
			Taints: []corev1.Taint{{Key: "kubernetes.ezghcloud.com/sandbox", Value: "true", Effect: corev1.TaintEffectNoSchedule}}},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	p := pod("app", "10.0.0.3", true, map[string]corev1.ConditionStatus{GateType("web"): ""})
	p.UID = sandboxPodUID
	p.Annotations = map[string]string{leaseKey + "node-uid": string(n.UID), leaseKey + "attempt": "3", leaseKey + "id": sandboxID, leaseKey + "profile": "ksp_bbbbbbbbbbbb"}
	p.Spec.SchedulerName, p.Spec.NodeName = ccm.SandboxScheduler, n.Name
	p.Spec.NodeSelector = map[string]string{ccm.SandboxLabel: "true"}
	p.Spec.Containers = []corev1.Container{{Name: "httpd", Ports: []corev1.ContainerPort{{Name: "server", ContainerPort: 8080, Protocol: corev1.ProtocolTCP}}}}
	p.Status.Phase = corev1.PodRunning
	p.Status.PodIPs = append(p.Status.PodIPs, corev1.PodIP{IP: "fd00::3"})
	s := slice("sandbox", discoveryv1.AddressTypeIPv4, "http", 8080, ep{ip: p.Status.PodIP, pod: p.Name})
	s.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(svc, corev1.SchemeGroupVersion.WithKind("Service"))}
	s.Endpoints[0].NodeName = &p.Spec.NodeName
	s.Endpoints[0].TargetRef.UID = p.UID
	return reservation{svc, n, p, &s}
}

func (v reservation) setup(t *testing.T, extra ...client.Object) (*fakeEZGH, *TargetsReconciler, State) {
	t.Helper()
	objs := append(extra, v.pod, v.slice)
	if v.node != nil {
		objs = append(objs, v.node)
	}
	f, r, _, st := targetsSetup(t, v.service, objs...)
	cfg := testCfg
	cfg.Region = "us-west-1"
	r.Config = func() (config.Config, error) { return cfg, nil }
	f.reset()
	return f, r, st
}

func TestSandboxLBRegistersBoundGenerationAndDrainsOnTermination(t *testing.T) {
	v := reservedBackend()
	// An Ingress feeding another group from the same Service uses the same checks.
	f, r, st := v.setup(t)
	const l7 = "tgp_ingress"
	g := *f.groups[st.Groups["u1/http"]]
	g.Slug = l7
	f.groups[l7] = &g
	r.Backends = append(r.Backends, func(context.Context, client.Reader, *corev1.Service) ([]Backend, error) {
		return []Backend{{Group: l7, Port: "http", Owner: "shop/web"}}, nil
	})
	res, err := r.Reconcile(ctx, webKey)
	if err != nil || res.RequeueAfter != gatePoll || len(f.targets) != 2 || gateStatus(t, r, "app") == corev1.ConditionTrue {
		t.Fatal(res, err, f.log())
	}
	for i, body := range f.bodies {
		identity, _ := body["sandbox"].(map[string]any)
		if !maps.Equal(identity, map[string]any{"sandboxId": sandboxID, "podUid": sandboxPodUID, "attempt": float64(3)}) ||
			body["privateIpv4"] != "10.0.0.3" || body["port"] != float64(8080) || !strings.Contains(f.keys[i], sandboxID) || !strings.Contains(f.keys[i], sandboxPodUID) || !strings.Contains(f.keys[i], "-3-") {
			t.Fatalf("registration %v key %s", body, f.keys[i])
		}
	}
	for _, target := range f.targets {
		target.State = "healthy"
	}
	f.reset()
	if res, err := r.Reconcile(ctx, webKey); err != nil || res.RequeueAfter != 0 || gateStatus(t, r, "app") != corev1.ConditionTrue || len(f.log()) != 0 {
		t.Fatal(res, err, f.log())
	}
	// The gate update arrives before kubelet and the EndpointSlice controller
	// observe it. Keep the registrations through that transition.
	if _, err := r.Reconcile(ctx, webKey); err != nil || len(f.log()) != 0 {
		t.Fatal(err, f.log())
	}
	// Even if the slice lags and the gate has already opened, removal starts a drain.
	if err := r.Client.Delete(ctx, v.pod); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, webKey); err != nil || len(f.log()) != 2 {
		t.Fatal(err, f.log())
	}
	for _, target := range f.targets {
		if target.State != "draining" {
			t.Fatal(target)
		}
	}
}

func TestSandboxLBRejectsUnboundEndpoints(t *testing.T) {
	for name, mutate := range map[string]func(*reservation){
		"no Node":            func(v *reservation) { v.node = nil },
		"foreign region":     func(v *reservation) { v.node.Spec.ProviderID = "ezgh-sandbox://other/" + sandboxID },
		"mixed Compute":      func(v *reservation) { v.node.Labels[ccm.NodeGroupLabel] = "kng_a" },
		"Node unavailable":   func(v *reservation) { v.node.Status.Conditions[0].Status = corev1.ConditionUnknown },
		"Node UID reused":    func(v *reservation) { v.pod.Annotations[leaseKey+"node-uid"] = "different" },
		"old attempt":        func(v *reservation) { v.pod.Annotations[leaseKey+"attempt"] = "2" },
		"other Sandbox":      func(v *reservation) { v.pod.Annotations[leaseKey+"id"] = "sbx_yyyyyyyyyyyy" },
		"wrong scheduler":    func(v *reservation) { v.pod.Spec.SchedulerName = corev1.DefaultSchedulerName },
		"missing selector":   func(v *reservation) { v.pod.Spec.NodeSelector = nil },
		"Pod name reused":    func(v *reservation) { v.pod.UID = "different" },
		"other profile":      func(v *reservation) { v.pod.Annotations[leaseKey+"profile"] = "ksp_zzzzzzzzzzzz" },
		"other address":      func(v *reservation) { v.pod.Status.PodIPs[1].IP = "fd00::7" },
		"finished Pod":       func(v *reservation) { v.pod.Status.Phase = corev1.PodSucceeded },
		"closing":            func(v *reservation) { v.pod.Annotations[leaseKey+"close-deadline"] = "2026-12-21T08:00:00Z" },
		"other host":         func(v *reservation) { v.pod.Status.HostIP = "10.0.0.8" },
		"host networking":    func(v *reservation) { v.pod.Spec.HostNetwork = true },
		"unready containers": func(v *reservation) { v.pod.Status.Conditions[0].Status = corev1.ConditionFalse },
		"terminating":        func(v *reservation) { v.slice.Endpoints[0].Conditions.Terminating = ptr.To(true) },
		"raw Pod IP":         func(v *reservation) { v.slice.Endpoints[0].TargetRef = nil; v.slice.Endpoints[0].NodeName = nil },
		"raw IP after Node removal": func(v *reservation) {
			v.node = nil
			v.slice.Endpoints[0].TargetRef = nil
			v.slice.Endpoints[0].NodeName = nil
		},
		"raw Node IP": func(v *reservation) {
			v.slice.Endpoints[0].Addresses = []string{"10.0.0.2"}
			v.slice.Endpoints[0].TargetRef = nil
			v.slice.Endpoints[0].NodeName = nil
		},
		"mismatched ref":  func(v *reservation) { v.slice.Endpoints[0].TargetRef.UID = "different" },
		"wrong Node":      func(v *reservation) { v.slice.Endpoints[0].NodeName = ptr.To("ins-abc") },
		"other namespace": func(v *reservation) { v.slice.Endpoints[0].TargetRef.Namespace = "other" },
		"wrong port":      func(v *reservation) { v.slice.Ports[0].Port = ptr.To(int32(9080)) },
		"old Service UID": func(v *reservation) { v.slice.OwnerReferences[0].UID = "different" },
		"no selector":     func(v *reservation) { v.service.Spec.Selector = nil },
		"wrong selector":  func(v *reservation) { v.pod.Labels["app"] = "another" },
		"unleased IP":     func(v *reservation) { v.slice.Endpoints[0].Addresses = []string{"10.0.0.8"} },
	} {
		t.Run(name, func(t *testing.T) {
			v := reservedBackend()
			v.slice.Endpoints[0].Conditions.Ready = ptr.To(true)
			mutate(&v)
			f, r, _ := v.setup(t)
			if _, err := r.Reconcile(ctx, webKey); err != nil || len(f.log()) != 0 || gateStatus(t, r, "app") == corev1.ConditionTrue {
				t.Fatal(err, f.log())
			}
		})
	}
}

func TestSandboxLBMixedService(t *testing.T) {
	v := reservedBackend()
	ordinary := pod("worker", "10.0.0.7", true, nil)
	v.slice.Endpoints = append(v.slice.Endpoints, slice("other", discoveryv1.AddressTypeIPv4, "http", 8080, ep{ip: ordinary.Status.PodIP, pod: ordinary.Name, ready: true}).Endpoints...)
	v.node.Spec.Unschedulable = false
	f, r, _ := v.setup(t, ordinary)
	if _, err := r.Reconcile(ctx, webKey); err != nil || len(f.log()) != 1 || !maps.Equal(f.bodies[0], map[string]any{"privateIpv4": "10.0.0.7", "port": float64(8080)}) {
		t.Fatal(err, f.bodies)
	}
}

func TestSandboxLBWaitsForOldGenerationToDrain(t *testing.T) {
	for name, change := range map[string]func(*lbapi.KubernetesTarget){
		"unqualified": func(t *lbapi.KubernetesTarget) { t.Sandbox = nil },
		"Pod UID":     func(t *lbapi.KubernetesTarget) { t.Sandbox.PodUID = "0193c111-bb88-7000-9aaa-555555555555" },
		"Sandbox":     func(t *lbapi.KubernetesTarget) { t.Sandbox.SandboxID = "sbx_cccccccccccc" },
		"attempt":     func(t *lbapi.KubernetesTarget) { t.Sandbox.Attempt = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			f, r, _ := reservedBackend().setup(t)
			if _, err := r.Reconcile(ctx, webKey); err != nil || len(f.targets) != 1 {
				t.Fatal(err, f.log())
			}
			key := f.keys[0]
			for _, old := range f.targets {
				change(old)
				old.State = "healthy"
			}
			f.reset()
			if res, err := r.Reconcile(ctx, webKey); err != nil || res.RequeueAfter != gatePoll || len(f.log()) != 1 || !strings.HasPrefix(f.log()[0], "DELETE ") || gateStatus(t, r, "app") == corev1.ConditionTrue {
				t.Fatal(res, err, f.log())
			}
			f.reset()
			if res, err := r.Reconcile(ctx, webKey); err != nil || res.RequeueAfter != gatePoll || len(f.log()) != 0 {
				t.Fatal(res, err, f.log())
			}
			clear(f.targets)
			if res, err := r.Reconcile(ctx, webKey); err != nil || res.RequeueAfter != gatePoll || len(f.log()) != 1 || f.keys[0] == key || gateStatus(t, r, "app") == corev1.ConditionTrue {
				t.Fatal(res, err, f.log())
			}
		})
	}
}

func TestSandboxLBRefusedLeaseNeverFallsBack(t *testing.T) {
	for _, refusal := range [][2]string{{"409", "sandbox_lease_unavailable"}, {"400", "invalid_request"}, {"403", "access_denied"}, {"409", "vpc_mismatch"}} {
		t.Run(refusal[1], func(t *testing.T) {
			v := reservedBackend()
			ordinary := pod("worker", "10.0.0.7", true, map[string]corev1.ConditionStatus{GateType("web"): ""})
			v.slice.Endpoints = append(v.slice.Endpoints, slice("ordinary", discoveryv1.AddressTypeIPv4, "http", 8080, ep{ip: ordinary.Status.PodIP, pod: ordinary.Name}).Endpoints...)
			f, r, st := v.setup(t, ordinary)
			f.fail["POST /target-groups/"+st.Groups["u1/http"]+"/targets"] = refusal
			if _, err := r.Reconcile(ctx, webKey); ezghclient.Code(err) != refusal[1] || len(f.targets) != 1 || gateStatus(t, r, "app") == corev1.ConditionTrue {
				t.Fatal(err, f.log())
			}
			for _, target := range f.targets {
				if target.Sandbox != nil || target.PrivateIPv4 != ordinary.Status.PodIP {
					t.Fatal(target)
				}
				target.State = "healthy"
			}
			f.fail["POST /target-groups/"+st.Groups["u1/http"]+"/targets"] = refusal
			if _, err := r.Reconcile(ctx, webKey); ezghclient.Code(err) != refusal[1] || gateStatus(t, r, "worker") != corev1.ConditionTrue || gateStatus(t, r, "app") == corev1.ConditionTrue {
				t.Fatal(err, f.log())
			}
		})
	}
}

type failedList struct{ client.Reader }

func (failedList) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("API unavailable")
}

func TestSandboxLBRequiresLiveBinding(t *testing.T) {
	v := reservedBackend()
	f, r, _ := v.setup(t)
	if _, err := r.Reconcile(ctx, webKey); err != nil || len(f.targets) != 1 {
		t.Fatal(err, f.log())
	}
	for _, tgt := range f.targets {
		tgt.State = "healthy"
	}
	f.reset()
	r.APIReader = failedList{r.Client}
	if _, err := r.Reconcile(ctx, webKey); err == nil || len(f.log()) != 0 || gateStatus(t, r, "app") == corev1.ConditionTrue {
		t.Fatal(err, f.log())
	}
	// Informers still have an active Pod, but its terminal state is already
	// persisted. The live read must prevent stale health and start a drain.
	live := v.pod.DeepCopy()
	live.Status.Phase = corev1.PodFailed
	r.APIReader = fake.NewClientBuilder().WithObjects(v.service, v.node, live).Build()
	if _, err := r.Reconcile(ctx, webKey); err != nil || len(f.log()) != 1 || !strings.HasPrefix(f.log()[0], "DELETE ") || gateStatus(t, r, "app") == corev1.ConditionTrue {
		t.Fatal(err, f.log())
	}
}

func TestSandboxLBWatchFollowsUngatedAndForgedEndpoints(t *testing.T) {
	v := reservedBackend()
	v.pod.Spec.ReadinessGates = nil
	other := slice("manual", discoveryv1.AddressTypeIPv4, "http", 8080, ep{ip: "10.0.0.2", ready: true})
	other.Namespace = "other"
	other.Endpoints[0].TargetRef = nil
	r := TargetsReconciler{Client: fake.NewClientBuilder().WithIndex(&discoveryv1.EndpointSlice{}, endpointAddressIndex, endpointAddresses).WithObjects(v.slice, &other).Build()}
	if got := r.podServices(ctx, v.pod); len(got) != 1 || got[0] != webKey {
		t.Fatal(got)
	}
	if got := r.nodeServices(ctx, v.node); len(got) != 2 || got[0].Namespace == got[1].Namespace {
		t.Fatal(got)
	}
	n := v.node.DeepCopy()
	n.Status.Conditions[0].LastHeartbeatTime = metav1.Now()
	if sandboxNodeChanged(v.node, n) {
		t.Fatal("heartbeat caused a target sync")
	}
	n.Status.Conditions[0].Status = corev1.ConditionFalse
	if !sandboxNodeChanged(v.node, n) {
		t.Fatal("missed loss of node readiness")
	}
}

func TestSandboxLBGateVersionConflict(t *testing.T) {
	v := reservedBackend()
	_, r, _ := v.setup(t)
	pods, err := r.pods(ctx, "shop")
	if err != nil || len(pods) != 1 {
		t.Fatal(err)
	}
	newer := pods[0].DeepCopy()
	newer.Labels["app"] = "other"
	if err := r.Client.Update(ctx, newer); err != nil {
		t.Fatal(err)
	}
	if _, err := r.gates(ctx, "web", pods, nil, nil, nil, nil); err == nil || gateStatus(t, r, "app") == corev1.ConditionTrue {
		t.Fatal("stale Pod inherited a gate", err)
	}
}

func TestSandboxLBRetainedPodCannotClaimReusedOrdinaryIP(t *testing.T) {
	v := reservedBackend()
	v.node = nil
	v.pod.Status.Phase = corev1.PodSucceeded
	ordinary := pod("worker", v.pod.Status.PodIP, true, map[string]corev1.ConditionStatus{GateType("web"): ""})
	v.slice.Endpoints = slice("ordinary", discoveryv1.AddressTypeIPv4, "http", 8080, ep{ip: ordinary.Status.PodIP, pod: ordinary.Name}).Endpoints
	f, r, _ := v.setup(t, ordinary)
	if _, err := r.Reconcile(ctx, webKey); err != nil || len(f.targets) != 1 {
		t.Fatal(err, f.log())
	}
	for _, target := range f.targets {
		if target.Sandbox != nil {
			t.Fatal("retained Pod supplied an old generation")
		}
		target.State = "healthy"
	}
	if _, err := r.Reconcile(ctx, webKey); err != nil || gateStatus(t, r, "worker") != corev1.ConditionTrue || gateStatus(t, r, "app") == corev1.ConditionTrue {
		t.Fatal(err, f.log())
	}
}

func TestSandboxLBRequiresRegistrationEcho(t *testing.T) {
	f, r, _ := reservedBackend().setup(t)
	f.omitLease = true
	if _, err := r.Reconcile(ctx, webKey); err == nil || gateStatus(t, r, "app") == corev1.ConditionTrue {
		t.Fatal("accepted an unqualified response", err)
	}
	for _, target := range f.targets {
		target.State = "healthy"
	}
	f.reset()
	if _, err := r.Reconcile(ctx, webKey); err != nil || len(f.log()) != 1 || !strings.HasPrefix(f.log()[0], "DELETE ") || gateStatus(t, r, "app") == corev1.ConditionTrue {
		t.Fatal(err, f.log())
	}
}

func TestSandboxLBRejectsConflictingLeases(t *testing.T) {
	v := reservedBackend()
	other := v.node.DeepCopy()
	other.Name, other.UID = "sbx_cccccccccccc", "0193c111-bb88-7000-9aaa-555555555555"
	other.Spec.ProviderID = "ezgh-sandbox://us-west-1/sbx_cccccccccccc"
	other.Annotations[leaseKey+"namespace"] = "other"
	f, r, _ := v.setup(t, other)
	if _, err := r.Reconcile(ctx, webKey); err != nil || len(f.log()) != 0 {
		t.Fatal(err, f.log())
	}
}

func TestSandboxLBUngatedReadiness(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		ready, publish, register bool
	}{
		{"ready", true, false, true},
		{"stale slice", false, false, false},
		{"explicitly publish unready", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := reservedBackend()
			v.service.Spec.PublishNotReadyAddresses = tc.publish
			v.pod.Spec.ReadinessGates = nil
			v.pod.Spec.InitContainers = v.pod.Spec.Containers
			v.pod.Spec.InitContainers[0].RestartPolicy = ptr.To(corev1.ContainerRestartPolicyAlways)
			v.pod.Spec.Containers = []corev1.Container{{Name: "main"}}
			v.slice.Endpoints[0].Conditions.Ready = ptr.To(true)
			if tc.ready {
				v.pod.Status.Conditions[1].Status = corev1.ConditionTrue
			}
			f, r, _ := v.setup(t)
			if _, err := r.Reconcile(ctx, webKey); err != nil || (len(f.targets) == 1) != tc.register {
				t.Fatal(err, f.log())
			}
		})
	}
}
