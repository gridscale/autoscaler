package core

import (
	"context"

	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

// cleanUpTaintsForAllNodes removes the autoscaler's taints when it exits.
func (a *StaticAutoscaler) cleanUpTaintsForAllNodes() {
	// The main context is already cancelled at this point, so it can not be used for API calls.
	ctx := context.TODO()
	if readyNodes, err := a.ReadyNodeLister().List(); err != nil {
		klog.Errorf("Failed to list ready nodes, not cleaning up taints: %v", err)
	} else {
		taints.CleanAllToBeDeleted(ctx, readyNodes,
			a.AutoscalingContext.ClientSet, a.Recorder, a.CordonNodeBeforeTerminate)
		if a.AutoscalingContext.AutoscalingOptions.MaxBulkSoftTaintCount == 0 {
			// Clean old taints if soft taints handling is disabled
			taints.CleanAllTaints(ctx, readyNodes,
				a.AutoscalingContext.ClientSet, a.Recorder, taints.DeletionCandidateTaintKey, false)
		}
	}
	a.initialized = true
}
