package main

import (
	"crypto/sha512"
	"fmt"
	"time"

	"github.com/glide-im/glide/im_service/client"
	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/rpc"
	"github.com/glide-im/glide/pkg/subscription"
	"github.com/glide-im/glide/pkg/subscription/subscription_impl"
)

var imServiceRpcCli *client.Client

func initialize() {
	var err error
	imServiceRpcCli, err = client.NewClient(&rpc.ClientOptions{
		Addr: "127.0.0.1",
		Port: 8092,
		Name: "im_rpc_server",
	})
	if err != nil {
		panic(err)
	}
}

func main() {

	//ExampleUserLogin("1")

	initialize()
	ExampleCreateGroup("c1", "1")
	ExampleAddMember("c1", "2")
}

func ExampleUserLogin(uid string) {
	// 用户输入账号密码, 业务服务查询到 uid 后, 用网关密钥加密生成凭证, 返回给客户端,
	// 客户端连接网关后使用该凭证完成认证
	digest := sha512.Sum512([]byte("secret"))
	credential, err := gate.NewAesGCMCrypto(digest[:]).EncryptCredentials(&gate.ClientAuthCredentials{
		Type:       gate.ClientTypeUser,
		UserID:     uid,
		DeviceID:   "0",
		DeviceName: "example",
		Timestamp:  time.Now().UnixMilli(),
	})
	if err != nil {
		panic(err)
	}
	fmt.Println(string(credential))
}

func ExampleCreateGroup(channelId, adminId string) {

	info := &subscription.ChanInfo{
		ID:      subscription.ChanID(channelId),
		Muted:   false,
		Blocked: false,
		Closed:  false,
	}
	// 创建频道
	err := imServiceRpcCli.CreateChannel(info.ID, info)
	if err != nil {
		panic(err)
	}

	// 添加创建者到频道
	err = imServiceRpcCli.Subscribe(subscription.ChanID(channelId), subscription.SubscriberID(adminId),
		&subscription_impl.SubscriberOptions{Perm: subscription_impl.PermAdmin})
	if err != nil {
		panic(err)
	}
	// 邀请其他成员
	// ...
}

func ExampleAddMember(channelId, memberId string) {

	err := imServiceRpcCli.Subscribe(subscription.ChanID(channelId), subscription.SubscriberID(memberId),
		&subscription_impl.SubscriberOptions{Perm: subscription_impl.PermRead})
	if err != nil {
		panic(err)
	}
}
