package main

import (
	"hash/fnv"
	"os"
	"runtime"

	"github.com/glide-im/glide/config"
	"github.com/glide-im/glide/internal/imrpc"
	"github.com/glide-im/glide/internal/message_store_db"
	"github.com/glide-im/glide/internal/pkg/db"
	"github.com/glide-im/glide/internal/world_channel"
	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/messaging"
	"github.com/glide-im/glide/pkg/metrics"
	"github.com/glide-im/glide/pkg/mid"
	"github.com/glide-im/glide/pkg/rpc"
	"github.com/glide-im/glide/pkg/store"
	"github.com/glide-im/glide/pkg/subscription"
)

func main() {

	config.MustLoad()
	if err := logger.SetLevel(config.Log.Level); err != nil {
		panic(err)
	}
	configureRuntime()
	// Node-distinct bits for message ID generation (snowflake layout).
	nodeHash := fnv.New32a()
	_, _ = nodeHash.Write([]byte(config.WsServer.ID))
	mid.SetNode(int64(nodeHash.Sum32()))

	if config.Metrics.Enabled {
		go func() {
			logger.I("metrics listening on http://%s:%d/metrics", config.Metrics.Addr, config.Metrics.Port)
			if err := metrics.ListenAndServe(config.Metrics.Addr, config.Metrics.Port); err != nil {
				logger.E("metrics server error: %v", err)
			}
		}()
	}

	err := db.Init(nil, &db.RedisConfig{
		Host:     config.Redis.Host,
		Port:     config.Redis.Port,
		Password: config.Redis.Password,
		Db:       config.Redis.Db,
	})
	if err != nil {
		panic(err)
	}

	gateway, err := gate.NewWebsocketServer(
		config.WsServer.ID,
		config.WsServer.Addr,
		config.WsServer.Port,
		config.Common.SecretKey,
	)
	if err != nil {
		panic(err)
	}

	var cStore store.MessageStore = &message_store_db.IdleChatMessageStore{}
	var sStore store.SubscriptionStore = &message_store_db.IdleSubscriptionStore{}
	storeBackend := "idle"

	if config.Common.StoreMessageHistory {
		if config.Kafka != nil && len(config.Kafka.Address) != 0 {
			producer, err := store.NewKafkaProducer(config.Kafka.Address)
			if err != nil {
				panic(err)
			}
			cStore = producer
			sStore = producer
			storeBackend = "kafka"
			logger.D("Kafka is configured, all message will push to kafka: %v", config.Kafka.Address)
		} else {
			dbStore, err := message_store_db.New(config.MySql)
			if err != nil {
				panic(err)
			}
			cStore = dbStore
			sStore = &message_store_db.SubscriptionMessageStore{}
			storeBackend = "mysql"
		}

	} else {
		logger.D("Common.StoreMessageHistory is false, message history will not be stored")
	}
	cStore = store.InstrumentMessageStore(storeBackend, cStore)
	sStore = store.InstrumentSubscriptionStore(storeBackend, sStore)

	handler, err := messaging.NewHandlerWithOptions(gateway, &messaging.MessageHandlerOptions{
		MessageStore:           cStore,
		DontInitDefaultHandler: false,
		NotifyOnErr:            true,
		DirectDispatch:         config.Common.DirectDispatch,
	})
	if err != nil {
		panic(err)
	}
	messaging.StoreOfflineMessage = config.Common.StoreOfflineMessage

	subscriptionService, err := subscription.NewSubscriptionWithOptions(subscription.Options{
		Gateway:       gateway,
		MessageStore:  sStore,
		SequenceStore: sStore,
	})
	if err != nil {
		panic(err)
	}
	defer func() {
		if closeErr := subscriptionService.Close(); closeErr != nil {
			logger.E("close subscription service: %v", closeErr)
		}
	}()

	handler.SetSubscription(subscriptionService)
	handler.SetGate(gateway)

	go func() {
		logger.D("websocket listening on %s:%d", config.WsServer.Addr, config.WsServer.Port)

		gateway.SetMessageHandler(func(cliInfo *gate.Info, message *messages.GlideMessage) {
			e := handler.Handle(cliInfo, message)
			if e != nil {
				logger.E("error: %v", e)
			}
		})

		err = gateway.Run()
		if err != nil {
			panic(err)
		}
	}()

	if !config.Common.DisableWorldChannel {
		err = world_channel.EnableWorldChannel(subscription.NewSubscribeWrap(subscriptionService))
		if err != nil {
			panic(err)
		}
	}

	rpcOpts := rpc.ServerOptions{
		Name:    config.IMService.Name,
		Network: config.IMService.Network,
		Addr:    config.IMService.Addr,
		Port:    config.IMService.Port,
	}
	logger.D("rpc %s listening on %s %s:%d", rpcOpts.Name, rpcOpts.Network, rpcOpts.Addr, rpcOpts.Port)
	err = imrpc.RunRpcService(&rpcOpts, gateway, subscriptionService)
	if err != nil {
		panic(err)
	}
}

// configureRuntime bounds GOMAXPROCS. On many-core hosts the default (all CPUs)
// causes severe scheduler free-G list contention for connection-heavy IM
// workloads: profiling showed ~60% of CPU spent in runtime.(*lfstack).pop at
// GOMAXPROCS=768. Explicit config wins, then the environment variable, then a
// clamp to 32.
func configureRuntime() {
	if config.Common.MaxProcs > 0 {
		runtime.GOMAXPROCS(config.Common.MaxProcs)
		logger.I("GOMAXPROCS set to %d from CommonConf.MaxProcs", config.Common.MaxProcs)
		return
	}
	if os.Getenv("GOMAXPROCS") != "" {
		return
	}
	if n := runtime.NumCPU(); n > 32 {
		runtime.GOMAXPROCS(32)
		logger.I("GOMAXPROCS clamped to 32 (host has %d CPUs); override with CommonConf.MaxProcs or GOMAXPROCS", n)
	}
}
