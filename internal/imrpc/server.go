package imrpc

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/glide-im/glide/api/imv1"
	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/rpc"
	"github.com/glide-im/glide/pkg/subscription"
)

type GatewayRpcServer interface {
	UpdateClient(ctx context.Context, request *imv1.UpdateClient, response *imv1.Response) error

	EnqueueMessage(ctx context.Context, request *imv1.EnqueueMessageRequest, response *imv1.Response) error
}

type SubscriptionRpcServer interface {
	Subscribe(ctx context.Context, request *imv1.SubscribeRequest, response *imv1.Response) error

	UnSubscribe(ctx context.Context, request *imv1.UnsubscribeRequest, response *imv1.Response) error

	UpdateSubscriber(ctx context.Context, request *imv1.UpdateSubscriberRequest, response *imv1.Response) error

	RemoveChannel(ctx context.Context, request *imv1.RemoveChannelRequest, response *imv1.Response) error

	CreateChannel(ctx context.Context, request *imv1.CreateChannelRequest, response *imv1.Response) error

	UpdateChannel(ctx context.Context, request *imv1.UpdateChannelRequest, response *imv1.Response) error

	Publish(ctx context.Context, request *imv1.PublishRequest, response *imv1.Response) error
}

type IMRpcService struct {
	gateway gate.Server
	sub     subscription.SubscribeWrap
}

func RunRpcService(options *rpc.ServerOptions, gate gate.Server, subscribe subscription.Subscribe) error {
	server := rpc.NewBaseServer(options)
	rpcServer := IMRpcService{
		gateway: gate,
		sub:     subscription.NewSubscribeWrap(subscribe),
	}
	server.Register(options.Name, &rpcServer)
	return server.Run()
}

func (r *IMRpcService) UpdateClient(ctx context.Context, request *imv1.UpdateClient, response *imv1.Response) error {
	id := gate.ID(request.GetId())

	var err error
	switch request.Type {
	case imv1.UpdateClient_UpdateID:
		err = r.gateway.SetClientID(id, gate.ID(request.GetNewId()))
		break
	case imv1.UpdateClient_Close:
		err = r.gateway.ExitClient(id)
		break
	case imv1.UpdateClient_UpdateSecret:
		secrets := &gate.ClientSecrets{
			MessageDeliverSecret: request.GetSecret(),
		}
		gt := r.gateway
		err2 := gt.UpdateClient(id, secrets)
		if err2 != nil {
			err = err2
		}
		break
	default:
		err = errors.New("unknown update type")
	}
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
	} else {
		response.Code = int32(imv1.Response_OK)
	}
	return err
}

func (r *IMRpcService) EnqueueMessage(ctx context.Context, request *imv1.EnqueueMessageRequest, response *imv1.Response) error {

	msg := messages.GlideMessage{}
	err := json.Unmarshal(request.Msg, &msg)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
		return nil
	}

	err = r.gateway.EnqueueMessage(gate.ID(request.Id), &msg)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
	}
	return err
}

////////////////////////////////////// Subscription //////////////////////////////////////////////

func (r *IMRpcService) Subscribe(ctx context.Context, request *imv1.SubscribeRequest, response *imv1.Response) error {

	subscriberID := subscription.SubscriberID(request.SubscriberID)
	channelID := subscription.ChanID(request.ChannelID)

	info := subscription.SubscriberOptions{}
	err := json.Unmarshal(request.GetExtra(), &info)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
		return nil
	}

	err = r.sub.Subscribe(channelID, subscriberID, &info)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
	}
	return nil
}

func (r *IMRpcService) UnSubscribe(ctx context.Context, request *imv1.UnsubscribeRequest, response *imv1.Response) error {
	chanId := subscription.ChanID(request.ChannelID)
	subscriberId := subscription.SubscriberID(request.SubscriberID)
	err := r.sub.UnSubscribe(chanId, subscriberId)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
	}
	return nil
}

func (r *IMRpcService) UpdateSubscriber(ctx context.Context, request *imv1.UpdateSubscriberRequest, response *imv1.Response) error {

	chanId := subscription.ChanID(request.ChannelID)
	subscriberID := subscription.SubscriberID(request.SubscriberID)
	info := subscription.SubscriberOptions{}
	err := json.Unmarshal(request.GetExtra(), &info)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
		return nil
	}
	err = r.sub.UpdateSubscriber(chanId, subscriberID, &info)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
	}
	return nil
}

func (r *IMRpcService) RemoveChannel(ctx context.Context, request *imv1.RemoveChannelRequest, response *imv1.Response) error {
	chanId := subscription.ChanID(request.ChannelID)
	err := r.sub.RemoveChannel(chanId)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
	}
	return nil
}

func (r *IMRpcService) CreateChannel(ctx context.Context, request *imv1.CreateChannelRequest, response *imv1.Response) error {
	chanId := subscription.ChanID(request.ChannelID)
	info := fromRPCChannelInfo(chanId, request.GetChannelInfo())
	err := r.sub.CreateChannel(chanId, info)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
	}
	return nil
}

func (r *IMRpcService) UpdateChannel(ctx context.Context, request *imv1.UpdateChannelRequest, response *imv1.Response) error {
	chanId := subscription.ChanID(request.ChannelID)
	info := fromRPCChannelInfo(chanId, request.GetChannelInfo())
	err := r.sub.UpdateChannel(chanId, info)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
	}
	return nil
}

func fromRPCChannelInfo(id subscription.ChanID, info *imv1.ChannelInfo) *subscription.ChanInfo {
	if info == nil {
		return nil
	}
	result := &subscription.ChanInfo{
		ID:      id,
		Type:    subscription.ChanType(info.GetType()),
		Muted:   info.GetMuted(),
		Blocked: info.GetBlocked(),
		Closed:  info.GetClosed(),
	}
	if parent := info.GetParent(); parent != "" {
		parentID := subscription.ChanID(parent)
		result.Parent = &parentID
	}
	if len(info.GetChildren()) > 0 {
		result.Child = make([]subscription.ChanID, 0, len(info.GetChildren()))
		for _, child := range info.GetChildren() {
			result.Child = append(result.Child, subscription.ChanID(child))
		}
	}
	return result
}

func (r *IMRpcService) Publish(ctx context.Context, request *imv1.PublishRequest, response *imv1.Response) error {
	chanId := subscription.ChanID(request.ChannelID)
	msg := subscription.PublishMessage{}
	err := json.Unmarshal(request.GetMessage(), &msg)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
		return nil
	}
	err = r.sub.Publish(chanId, &msg)
	if err != nil {
		response.Code = int32(imv1.Response_ERROR)
		response.Msg = err.Error()
	}
	return nil
}
