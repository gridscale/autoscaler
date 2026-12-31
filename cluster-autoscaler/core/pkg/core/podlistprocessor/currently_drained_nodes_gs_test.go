package podlistprocessor

import (
	"context"

	apiv1 "k8s.io/api/core/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
)

var _ scaledown.Actuator = (*mockActuator)(nil)

func (m *mockActuator) StartDeletionForGridscaleProvider(ctx context.Context, _, _, _ []*apiv1.Node) (status.ScaleDownResult, []*status.ScaleDownNode, errors.AutoscalerError) {
	return m.StartDeletion(ctx, nil, nil)
}
