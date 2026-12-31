package actuation

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiv1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/deletiontracker"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/status"
	. "sigs.k8s.io/cluster-autoscaler/pkg/core/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/observers/nodegroupchange"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupconfig"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/options"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

func TestStartDeletionForGridscaleProvider(t *testing.T) {
	for name, tc := range map[string]struct {
		// poolSizes is the number of nodes in each pool, including the "-0" node.
		poolSizes map[string]int
		// empty are the names of the nodes the planner wants to remove.
		empty       []string
		wantResult  status.ScaleDownResult
		wantDeleted []string
	}{
		"removes the last nodes instead of the requested ones": {
			poolSizes:   map[string]int{"a": 5},
			empty:       []string{"a-1", "a-2"},
			wantResult:  status.ScaleDownNodeDeleteStarted,
			wantDeleted: []string{"a-3", "a-4"},
		},
		"orders nodes by index and not alphabetically": {
			poolSizes:   map[string]int{"a": 12},
			empty:       []string{"a-1", "a-2"},
			wantResult:  status.ScaleDownNodeDeleteStarted,
			wantDeleted: []string{"a-10", "a-11"},
		},
		"pools without nodes to remove do not stop the other pools": {
			poolSizes:   map[string]int{"a": 3, "b": 3, "c": 3, "d": 3, "e": 3, "f": 3},
			empty:       []string{"b-1", "e-1"},
			wantResult:  status.ScaleDownNodeDeleteStarted,
			wantDeleted: []string{"b-2", "e-2"},
		},
		"reports that nothing was deleted if there is nothing to remove": {
			poolSizes:  map[string]int{"a": 3, "b": 3},
			wantResult: status.ScaleDownNoNodeDeleted,
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var deleted []string
			provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleDown(func(_ string, node string) error {
				deleted = append(deleted, node)
				return nil
			}).Build()

			client := fake.NewSimpleClientset()
			byName := map[string]*apiv1.Node{}
			var candidates []*apiv1.Node
			for pool, size := range tc.poolSizes {
				provider.AddNodeGroup(pool, 1, 100, size)
				for i := 1; i < size; i++ { // The "-0" node is never a candidate.
					node := generateNode(fmt.Sprintf("%s-%d", pool, i))
					_, err := client.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
					require.NoError(t, err)
					provider.AddNode(pool, node)
					byName[node.Name] = node
					candidates = append(candidates, node)
				}
			}
			var empty []*apiv1.Node
			for _, nodeName := range tc.empty {
				empty = append(empty, byName[nodeName])
			}

			registry := kube_util.NewListerRegistry(nil, nil, kube_util.NewTestPodLister(nil),
				kube_util.NewTestPodDisruptionBudgetLister([]*policyv1.PodDisruptionBudget{}), nil, nil, nil, nil, nil)
			autoscalingCtx, err := NewScaleTestAutoscalingContext(config.AutoscalingOptions{
				MaxScaleDownParallelism:    10,
				MaxDrainParallelism:        10,
				MaxConcurrentNodesTainting: 5,
			}, client, registry, provider, nil, nil, nil)
			require.NoError(t, err)
			require.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(ctx, candidates, nil, nil, nil))

			tracker := deletiontracker.NewNodeDeletionTracker(0)
			actuator := NewActuator(&autoscalingCtx, nodegroupchange.NewNodeGroupChangeObserversList(), tracker,
				options.NodeDeleteOptions{}, nil, nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{}))

			result, scaledDown, typedErr := actuator.StartDeletionForGridscaleProvider(ctx, empty, nil, candidates)
			require.NoError(t, typedErr)
			assert.Equal(t, tc.wantResult, result)
			assert.ElementsMatch(t, tc.wantDeleted, deleted)

			var reported []string
			for _, node := range scaledDown {
				reported = append(reported, node.Node.Name)
			}
			assert.ElementsMatch(t, tc.wantDeleted, reported)

			inProgressEmpty, inProgressDrain := tracker.DeletionsInProgress()
			assert.Empty(t, inProgressEmpty)
			assert.Empty(t, inProgressDrain)

			nodes, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
			require.NoError(t, err)
			for _, node := range nodes.Items {
				assert.False(t, taints.HasToBeDeletedTaint(&node), "taint left on %s", node.Name)
			}
		})
	}
}
