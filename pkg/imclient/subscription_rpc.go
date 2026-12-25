package imclient

import (
	"context"
	"github.com/glide-im/glide/api/imv1"
	"github.com/glide-im/glide/pkg/rpc"
)

type subscriptionRpcClient struct {
	cli *rpc.BaseClient
}

func (s *subscriptionRpcClient) Close() error {
	return s.cli.Close()
}

func (s *subscriptionRpcClient) Subscribe(ctx context.Context, request *imv1.SubscribeRequest, response *imv1.Response) error {
	return s.cli.Call(ctx, "Subscribe", request, response)
}

func (s *subscriptionRpcClient) UnSubscribe(ctx context.Context, request *imv1.UnsubscribeRequest, response *imv1.Response) error {
	return s.cli.Call(ctx, "UnSubscribe", request, response)
}

func (s *subscriptionRpcClient) UpdateSubscriber(ctx context.Context, request *imv1.UpdateSubscriberRequest, response *imv1.Response) error {
	return s.cli.Call(ctx, "UpdateSubscriber", request, response)
}

func (s *subscriptionRpcClient) RemoveChannel(ctx context.Context, request *imv1.RemoveChannelRequest, response *imv1.Response) error {
	return s.cli.Call(ctx, "RemoveChannel", request, response)
}

func (s *subscriptionRpcClient) CreateChannel(ctx context.Context, request *imv1.CreateChannelRequest, response *imv1.Response) error {
	return s.cli.Call(ctx, "CreateChannel", request, response)
}

func (s *subscriptionRpcClient) UpdateChannel(ctx context.Context, request *imv1.UpdateChannelRequest, response *imv1.Response) error {
	return s.cli.Call(ctx, "UpdateChannel", request, response)
}

func (s *subscriptionRpcClient) Publish(ctx context.Context, request *imv1.PublishRequest, response *imv1.Response) error {
	return s.cli.Call(ctx, "Publish", request, response)
}
