package modules

import (
	"os"
	"gopkg.in/yaml.v3"
	"github.com/sirupsen/logrus"
	"sync"
)

var (
	Logger           = logrus.New()
	wg            sync.WaitGroup
	MaxQueryCount = 1000 // 最大允许查询条数
	asyncTasks   = make(map[string]string) // taskID -> 文件路径
	taskMutex    = &sync.Mutex{}
	Clusters      = make(map[string][]string) // 集群名 -> broker 列表
)

type KafkaCluster struct {
    Name    string   `yaml:"name"`
    Brokers []string `yaml:"brokers"`
}

type Config struct {
    KafkaClusters []KafkaCluster `yaml:"kafka_clusters"`
}

// ===== 加载配置 =====
func LoadConfig() {
    f, err := os.Open("config.yaml")
    if err != nil {
        panic(err)
    }
    defer f.Close()

    var cfg Config
    decoder := yaml.NewDecoder(f)
    if err := decoder.Decode(&cfg); err != nil {
        panic(err)
    }

    for _, cluster := range cfg.KafkaClusters {
        Clusters[cluster.Name] = cluster.Brokers
    }
}
