package imclient

import (
	"context"

	"github.com/glide-im/glide/api/imv1"
	"github.com/glide-im/glide/pkg/rpc"
)

type GatewayRpcClient struct {
	cli *rpc.BaseClient
}

func (I *GatewayRpcClient) UpdateClient(ctx context.Context, request *imv1.UpdateClient, response *imv1.Response) error {
	return I.cli.Call(ctx, "UpdateClient", request, response)
}

func (I *GatewayRpcClient) EnqueueMessage(ctx context.Context, request *imv1.EnqueueMessageRequest, response *imv1.Response) error {
	return I.cli.Call(ctx, "EnqueueMessage", request, response)
}
