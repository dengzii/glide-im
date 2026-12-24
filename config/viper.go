package config

import "github.com/spf13/viper"

var (
	Common    *CommonConf
	MySql     *MySqlConf
	WsServer  *WsServerConf
	IMService *IMRpcServerConf
	Redis     *RedisConf
	Kafka     *KafkaConf
	Metrics   *MetricsConf
	Log       *LogConf
)

type CommonConf struct {
	StoreOfflineMessage bool
	StoreMessageHistory bool
	SecretKey           string
	// DisableWorldChannel skips the online/offline broadcast channel. The
	// channel fans out every presence event to all online users (O(N^2) per
	// connection wave), which can overwhelm low-bandwidth clients.
	DisableWorldChannel bool
	// MaxProcs overrides runtime.GOMAXPROCS. 0 means auto: respect the
	// GOMAXPROCS environment variable, otherwise clamp to 32 on hosts with
	// more CPUs. Very large GOMAXPROCS values cause severe scheduler
	// free-G list contention for connection-heavy workloads.
	MaxProcs int
	// DirectDispatch runs message handlers on the connection read goroutine
	// instead of the worker pool, removing per-message goroutine wakeups.
	// Only enable when handler latency is small (e.g. idle message store);
	// a blocking store would stall per-connection reads.
	DirectDispatch bool
}

type WsServerConf struct {
	ID        string
	Addr      string
	Port      int
	JwtSecret string
}

type ApiHttpConf struct {
	Addr string
	Port int
}

type MetricsConf struct {
	Enabled bool
	Addr    string
	Port    int
}

type LogConf struct {
	Level string
}

type IMRpcServerConf struct {
	Addr    string
	Port    int
	Network string
	Etcd    []string
	Name    string
}

type KafkaConf struct {
	Address []string
}

type MySqlConf struct {
	Host     string
	Port     int
	Username string
	Password string
	Db       string
	Charset  string
}

type RedisConf struct {
	Host     string
	Port     int
	Password string
	Db       int
}

func MustLoad() {

	viper.SetConfigName("config.toml")
	viper.SetConfigType("toml")
	viper.AddConfigPath(".")
	viper.AddConfigPath("./_config_local")
	viper.AddConfigPath("./config")
	viper.AddConfigPath("/etc/")
	viper.AddConfigPath("$HOME/.config/")

	err := viper.ReadInConfig()
	if err != nil {
		panic(err)
	}
	c := struct {
		MySql       *MySqlConf
		Redis       *RedisConf
		WsServer    *WsServerConf
		IMRpcServer *IMRpcServerConf
		CommonConf  *CommonConf
		Kafka       *KafkaConf
		Metrics     *MetricsConf
		Log         *LogConf
	}{}

	err = viper.Unmarshal(&c)
	if err != nil {
		panic(err)
	}
	MySql = c.MySql
	WsServer = c.WsServer
	IMService = c.IMRpcServer
	Common = c.CommonConf
	Redis = c.Redis
	Kafka = c.Kafka
	Metrics = c.Metrics
	Log = c.Log
	if Log == nil {
		Log = &LogConf{}
	}
	if Log.Level == "" {
		Log.Level = "info"
	}
	if Metrics == nil {
		Metrics = &MetricsConf{Enabled: true}
	}
	if Metrics.Addr == "" {
		Metrics.Addr = "127.0.0.1"
	}
	if Metrics.Port == 0 {
		Metrics.Port = 9090
	}

	if Common == nil {
		panic("CommonConf is nil")
	}
	if c.MySql == nil {
		panic("mysql config is nil")
	}
	if c.WsServer == nil {
		panic("ws server config is nil")
	}
	if c.IMRpcServer == nil {
		panic("im rpc server config is nil")
	}
}
