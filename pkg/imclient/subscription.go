package imclient

import (
	"context"
	"encoding/json"

	"github.com/glide-im/glide/api/imv1"
	"github.com/glide-im/glide/pkg/rpc"
	"github.com/glide-im/glide/pkg/subscription"
)

type SubscriptionRpcImpl struct {
	rpcCli *subscriptionRpcClient
}

func NewSubscriptionRpcImplWithClient(cli *rpc.BaseClient) *SubscriptionRpcImpl {
	return &SubscriptionRpcImpl{
		rpcCli: &subscriptionRpcClient{cli: cli},
	}
}

func NewSubscriptionRpcImpl(opts *rpc.ClientOptions) (*SubscriptionRpcImpl, error) {
	client, err := rpc.NewBaseClient(opts)
	if err != nil {
		return nil, err
	}
	return NewSubscriptionRpcImplWithClient(client), nil
}

func (s *SubscriptionRpcImpl) Close() error {
	return s.rpcCli.Close()
}

func (s *SubscriptionRpcImpl) Subscribe(ch subscription.ChanID, id subscription.SubscriberID, extra interface{}) error {
	return s.SubscribeContext(context.Background(), ch, id, extra)
}

func (s *SubscriptionRpcImpl) SubscribeContext(ctx context.Context, ch subscription.ChanID, id subscription.SubscriberID, extra interface{}) error {
	marshaled, err := json.Marshal(extra)
	if err != nil {
		return err
	}
	request := &imv1.SubscribeRequest{
		ChannelID:    string(ch),
		SubscriberID: string(id),
		Extra:        marshaled,
	}
	reply := &imv1.Response{}
	if err := s.rpcCli.Subscribe(ctx, request, reply); err != nil {
		return err
	}
	return getResponseError(reply)
}

func (s *SubscriptionRpcImpl) UnSubscribe(ch subscription.ChanID, id subscription.SubscriberID) error {
	return s.UnSubscribeContext(context.Background(), ch, id)
}

func (s *SubscriptionRpcImpl) UnSubscribeContext(ctx context.Context, ch subscription.ChanID, id subscription.SubscriberID) error {
	request := &imv1.UnsubscribeRequest{
		ChannelID:    string(ch),
		SubscriberID: string(id),
	}
	reply := &imv1.Response{}
	if err := s.rpcCli.UnSubscribe(ctx, request, reply); err != nil {
		return err
	}
	return getResponseError(reply)
}

func (s *SubscriptionRpcImpl) UpdateSubscriber(ch subscription.ChanID, id subscription.SubscriberID, extra interface{}) error {
	return s.UpdateSubscriberContext(context.Background(), ch, id, extra)
}

func (s *SubscriptionRpcImpl) UpdateSubscriberContext(ctx context.Context, ch subscription.ChanID, id subscription.SubscriberID, extra interface{}) error {
	marshaled, err := json.Marshal(extra)
	if err != nil {
		return err
	}
	request := &imv1.UpdateSubscriberRequest{
		ChannelID:    string(ch),
		SubscriberID: string(id),
		Extra:        marshaled,
	}
	reply := &imv1.Response{}
	if err := s.rpcCli.UpdateSubscriber(ctx, request, reply); err != nil {
		return err
	}
	return getResponseError(reply)
}

func (s *SubscriptionRpcImpl) RemoveChannel(ch subscription.ChanID) error {
	return s.RemoveChannelContext(context.Background(), ch)
}

func (s *SubscriptionRpcImpl) RemoveChannelContext(ctx context.Context, ch subscription.ChanID) error {
	request := &imv1.RemoveChannelRequest{ChannelID: string(ch)}
	reply := &imv1.Response{}
	if err := s.rpcCli.RemoveChannel(ctx, request, reply); err != nil {
		return err
	}
	return getResponseError(reply)
}

func (s *SubscriptionRpcImpl) CreateChannel(ch subscription.ChanID, update *subscription.ChanInfo) error {
	return s.CreateChannelContext(context.Background(), ch, update)
}

func (s *SubscriptionRpcImpl) CreateChannelContext(ctx context.Context, ch subscription.ChanID, update *subscription.ChanInfo) error {
	request := &imv1.CreateChannelRequest{
		ChannelID:   string(ch),
		ChannelInfo: toRPCChannelInfo(update),
	}
	reply := &imv1.Response{}
	if err := s.rpcCli.CreateChannel(ctx, request, reply); err != nil {
		return err
	}
	return getResponseError(reply)
}

func (s *SubscriptionRpcImpl) UpdateChannel(ch subscription.ChanID, update *subscription.ChanInfo) error {
	return s.UpdateChannelContext(context.Background(), ch, update)
}

func (s *SubscriptionRpcImpl) UpdateChannelContext(ctx context.Context, ch subscription.ChanID, update *subscription.ChanInfo) error {
	request := &imv1.UpdateChannelRequest{
		ChannelID:   string(ch),
		ChannelInfo: toRPCChannelInfo(update),
	}
	reply := &imv1.Response{}
	if err := s.rpcCli.UpdateChannel(ctx, request, reply); err != nil {
		return err
	}
	return getResponseError(reply)
}

func (s *SubscriptionRpcImpl) Publish(ch subscription.ChanID, msg *subscription.PublishMessage) error {
	return s.PublishContext(context.Background(), ch, msg)
}

func (s *SubscriptionRpcImpl) PublishContext(ctx context.Context, ch subscription.ChanID, msg *subscription.PublishMessage) error {
	marshaled, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	request := &imv1.PublishRequest{
		ChannelID: string(ch),
		Message:   marshaled,
	}
	reply := &imv1.Response{}
	if err := s.rpcCli.Publish(ctx, request, reply); err != nil {
		return err
	}
	return getResponseError(reply)
}

func toRPCChannelInfo(info *subscription.ChanInfo) *imv1.ChannelInfo {
	if info == nil {
		return nil
	}
	children := make([]string, 0, len(info.Child))
	for _, child := range info.Child {
		children = append(children, string(child))
	}
	parent := ""
	if info.Parent != nil {
		parent = string(*info.Parent)
	}
	return &imv1.ChannelInfo{
		ID:       string(info.ID),
		Type:     int32(info.Type),
		Muted:    info.Muted,
		Blocked:  info.Blocked,
		Closed:   info.Closed,
		Parent:   parent,
		Children: children,
	}
}
