package v2beta1

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"
	"time"

	appsv2beta1 "github.com/emqx/emqx-operator/apis/apps/v2beta1"
	"github.com/emqx/emqx-operator/internal/handler"
	innerReq "github.com/emqx/emqx-operator/internal/requester"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/pointer"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func unreachableCoreScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, appsv1.AddToScheme(scheme))
	require.NoError(t, appsv2beta1.AddToScheme(scheme))
	return scheme
}

func unreachableCoreInstance() *appsv2beta1.EMQX {
	return &appsv2beta1.EMQX{
		ObjectMeta: metav1.ObjectMeta{Name: "emqx", Namespace: "default"},
		Spec: appsv2beta1.EMQXSpec{
			CoreTemplate: appsv2beta1.EMQXCoreTemplate{
				Spec: appsv2beta1.EMQXCoreTemplateSpec{
					EMQXReplicantTemplateSpec: appsv2beta1.EMQXReplicantTemplateSpec{Replicas: pointer.Int32(3)},
				},
			},
			ReplicantTemplate: &appsv2beta1.EMQXReplicantTemplate{
				Spec: appsv2beta1.EMQXReplicantTemplateSpec{Replicas: pointer.Int32(6)},
			},
		},
	}
}

func corePod(instance *appsv2beta1.EMQX, name, ip string, created time.Time, ready bool) *corev1.Pod {
	readyStatus := corev1.ConditionFalse
	if ready {
		readyStatus = corev1.ConditionTrue
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         instance.Namespace,
			Labels:            appsv2beta1.DefaultCoreLabels(instance),
			CreationTimestamp: metav1.NewTime(created),
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: readyStatus}},
		},
	}
}

func TestNewRequesterSkipsCoreThatIsNotReady(t *testing.T) {
	instance := unreachableCoreInstance()
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "emqx-bootstrap-api-key", Namespace: instance.Namespace},
		Data:       map[string][]byte{"bootstrap_api_key": []byte(appsv2beta1.DefaultBootstrapAPIKey + ":secret")},
	}
	start := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name     string
		pods     []client.Object
		wantHost string
	}{
		{
			name: "oldest core not ready",
			pods: []client.Object{
				corePod(instance, "emqx-core-0", "10.0.0.1", start, false),
				corePod(instance, "emqx-core-1", "10.0.0.2", start.Add(time.Minute), true),
			},
			wantHost: "10.0.0.2:18083",
		},
		{
			name: "no core ready",
			pods: []client.Object{
				corePod(instance, "emqx-core-0", "10.0.0.1", start, false),
				corePod(instance, "emqx-core-1", "10.0.0.2", start.Add(time.Minute), false),
			},
			wantHost: "10.0.0.1:18083",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k8sClient := fake.NewClientBuilder().
				WithScheme(unreachableCoreScheme(t)).
				WithObjects(append(tc.pods, secret)...).
				Build()

			r, err := newRequester(context.Background(), k8sClient, instance)
			require.NoError(t, err)
			require.NotNil(t, r)
			assert.Equal(t, tc.wantHost, r.GetHost())
		})
	}
}

func TestUpdateStatusKeepsNodesWhenAPIFails(t *testing.T) {
	failingRequester := &innerReq.FakeRequester{
		ReqFunc: func(string, url.URL, []byte, http.Header) (*http.Response, []byte, error) {
			return nil, nil, errors.New("dial tcp 10.0.0.1:18083: i/o timeout")
		},
	}
	newInstance := func() *appsv2beta1.EMQX {
		instance := unreachableCoreInstance()
		instance.Status.ReplicantNodes = []appsv2beta1.EMQXNode{{Node: "emqx@10.0.1.1", NodeStatus: "running", Role: "replicant"}}
		instance.Status.ReplicantNodesStatus.ReadyReplicas = 6
		instance.Status.ReplicantNodesStatus.UpdateRevision = "rs1"
		instance.Status.ReplicantNodesStatus.CurrentRevision = "rs1"
		instance.Status.CoreNodesStatus.ReadyReplicas = 3
		instance.Status.SetCondition(metav1.Condition{Type: appsv2beta1.Ready, Status: metav1.ConditionTrue, Reason: appsv2beta1.Ready})
		return instance
	}
	replicaSet := func(instance *appsv2beta1.EMQX, ready int32) *appsv1.ReplicaSet {
		labels := appsv2beta1.CloneAndAddLabel(appsv2beta1.DefaultReplicantLabels(instance), appsv2beta1.LabelsPodTemplateHashKey, "rs1")
		return &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{Name: "emqx-replicant-rs1", Namespace: instance.Namespace, Labels: labels, UID: "rs1"},
			Status:     appsv1.ReplicaSetStatus{Replicas: 6, ReadyReplicas: ready},
		}
	}

	for _, tc := range []struct {
		name      string
		readyPods int32
		wantReady bool
	}{
		{name: "replica set unchanged", readyPods: 6, wantReady: true},
		{name: "replica set lost a pod", readyPods: 5, wantReady: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seed := newInstance()
			k8sClient := fake.NewClientBuilder().
				WithScheme(unreachableCoreScheme(t)).
				WithObjects(seed, replicaSet(seed, tc.readyPods)).
				Build()
			instance := &appsv2beta1.EMQX{}
			require.NoError(t, k8sClient.Get(context.Background(), client.ObjectKeyFromObject(seed), instance))
			recorder := record.NewFakeRecorder(1)
			u := &updateStatus{
				EMQXReconciler: &EMQXReconciler{
					Handler:       &handler.Handler{Client: k8sClient},
					EventRecorder: recorder,
				},
			}

			result := u.reconcile(context.Background(), logr.Discard(), instance, failingRequester)

			require.NoError(t, result.err)
			assert.Contains(t, <-recorder.Events, "FailedToGetNodeStatuses")
			// The node snapshot survives, so the listener selector stays on the replicants.
			assert.Equal(t, int32(6), instance.Status.ReplicantNodesStatus.ReadyReplicas)
			assert.Equal(t, int32(3), instance.Status.CoreNodesStatus.ReadyReplicas)
			assert.Len(t, instance.Status.ReplicantNodes, 1)
			// Readiness still steps down on what Kubernetes reports.
			assert.Equal(t, tc.wantReady, instance.Status.IsConditionTrue(appsv2beta1.Ready))
		})
	}
}
