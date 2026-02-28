package modules

import (
	"sync"
	"time"
	"encoding/json"
	"net/http"
	"strings"
	"github.com/IBM/sarama"
	"log"
)

// 从 URL 参数中获取集群 brokers
func getClusterBrokers(w http.ResponseWriter, r *http.Request) ([]string, error) {
	cluster := r.URL.Query().Get("cluster")
	if cluster == "" {
		http.Error(w, "缺少 cluster 参数", http.StatusBadRequest)
		return nil, nil
	}
	brokers, ok := Clusters[cluster]
	if !ok {
		http.Error(w, "未知 cluster: "+cluster, http.StatusBadRequest)
		return nil, nil
	}
	return brokers, nil
}

func newAdmin(brokers []string) (sarama.ClusterAdmin, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V2_4_0_0 // 兼容Kafka 2.4~2.8
	return sarama.NewClusterAdmin(brokers, config)
}

// ------------------ API ------------------

// 返回集群列表
func ListClusters(w http.ResponseWriter, r *http.Request) {
	names := []string{}
	for k := range Clusters {
		names = append(names, k)
	}
	_ = json.NewEncoder(w).Encode(names)
}

// 获取 Topic
func GetTopics(w http.ResponseWriter, r *http.Request) {
	brokers, err := getClusterBrokers(w, r)
	if brokers == nil {
		return
	}
	admin, err := newAdmin(brokers)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	defer admin.Close()

	topics, err := admin.ListTopics()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	var topicNames []string
	for t := range topics {
		if !strings.HasPrefix(t, "__") {
			topicNames = append(topicNames, t)
		}
	}
	_ = json.NewEncoder(w).Encode(topicNames)
}

// ----------- 缓存结构 -----------
type groupCacheItem struct {
	Time   time.Time
	Groups []string
}
var groupsCache sync.Map // key: cluster:topic, value: groupCacheItem
const cacheTTL = 300 * time.Second // 缓存有效期

// func GetGroups(w http.ResponseWriter, r *http.Request) {
// 	cluster := r.URL.Query().Get("cluster")
// 	topic := r.URL.Query().Get("topic")

// 	if cluster == "" {
// 		http.Error(w, "缺少 cluster 参数", 400)
// 		return
// 	}
// 	if topic == "" {
// 		json.NewEncoder(w).Encode([]string{}) // 主题为空返回空
// 		return
// 	}

// 	groups := GetGroupsByTopic(cluster, topic)
// 	json.NewEncoder(w).Encode(groups)
// }


// 获取 Groups（可筛选 topic）
func GetGroups(w http.ResponseWriter, r *http.Request) {
	cluster := r.URL.Query().Get("cluster")
	topic := r.URL.Query().Get("topic")
	cacheKey := cluster + ":" + topic

	// 缓存命中，直接返回
	if v, ok := groupsCache.Load(cacheKey); ok {
		item := v.(groupCacheItem)
		if time.Since(item.Time) < cacheTTL {
			_ = json.NewEncoder(w).Encode(item.Groups)
			return
		}
	}

	// 获取 brokers
	brokers, err := getClusterBrokers(w, r)
	if brokers == nil {
		return
	}

	admin, err := newAdmin(brokers)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	defer admin.Close()

	// 3获取 group 列表（ListConsumerGroups）
	groups, err := admin.ListConsumerGroups()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	if len(groups) == 0 {
		_ = json.NewEncoder(w).Encode([]string{})
		return
	}
	
	// ---- 过滤 consumer 类型 ----
	filtered := make(map[string]string)
	for g, t := range groups {
		if t == "consumer" {
			filtered[g] = t
		}
	}

	// 预筛选 Group ID，减少 Describe 数量
	allGroupIDs := make([]string, 0, len(groups))
	for g := range filtered {
		allGroupIDs = append(allGroupIDs, g)
	}

	if len(allGroupIDs) == 0 {
		_ = json.NewEncoder(w).Encode([]string{})
		return
	}

	// 并发 DescribeConsumerGroups（批量分片）
	const batchSize = 100
	var wg sync.WaitGroup
	var mu sync.Mutex
	var allDescs []*sarama.GroupDescription

	for i := 0; i < len(allGroupIDs); i += batchSize {
		end := i + batchSize
		if end > len(allGroupIDs) {
			end = len(allGroupIDs)
		}
		batch := allGroupIDs[i:end]

		wg.Add(1)
		go func(batch []string) {
			defer wg.Done()
			desc, err := admin.DescribeConsumerGroups(batch)
			if err != nil {
				log.Println("DescribeConsumerGroups error: %v", err)
				return
			}
			mu.Lock()
			allDescs = append(allDescs, desc...)
			mu.Unlock()
		}(batch)
	}
	wg.Wait()

	// 从 Describe 过滤 topic
	result := make(map[string]bool)
	for _, d := range allDescs {
		if d == nil {
			continue
		}

		if d.ProtocolType != "consumer" {
			continue
		}
		// 空 group 也算（未指定 topic 时）
		if len(d.Members) == 0 && topic == "" {
			result[d.GroupId] = true
			continue
		}

		for _, m := range d.Members {
			if m == nil {
				continue
			}
			meta, err := m.GetMemberMetadata()
			if err != nil || meta == nil {
				continue
			}
			for _, t := range meta.Topics {
				if topic == "" || strings.Contains(strings.ToLower(t), strings.ToLower(topic)) {
					result[d.GroupId] = true
					break
				}
			}
			if result[d.GroupId] {
				break
			}
		}
	}

	// 输出结果 + 写入缓存
	groupNames := make([]string, 0, len(result))
	for g := range result {
		groupNames = append(groupNames, g)
	}

	groupsCache.Store(cacheKey, groupCacheItem{
		Time:   time.Now(),
		Groups: groupNames,
	})

	_ = json.NewEncoder(w).Encode(groupNames)
}

// 获取 group 详情（列出 Client、分区、Lag）
func GetGroupDetail(w http.ResponseWriter, r *http.Request) {
	brokers, err := getClusterBrokers(w, r)
	if brokers == nil {
		return
	}
	group := r.URL.Query().Get("group")
	topic := r.URL.Query().Get("topic")

	admin, err := newAdmin(brokers)
	if err != nil {
		http.Error(w, "创建 admin 失败: "+err.Error(), 500)
		return
	}
	defer admin.Close()

	client, err := sarama.NewClient(brokers, sarama.NewConfig())
	if err != nil {
		http.Error(w, "创建 client 失败: "+err.Error(), 500)
		return
	}
	defer client.Close()

	partitions, err := client.Partitions(topic)
	if err != nil {
		http.Error(w, "获取分区失败: "+err.Error(), 500)
		return
	}

	offsets, err := admin.ListConsumerGroupOffsets(group, map[string][]int32{topic: partitions})
	if err != nil {
		http.Error(w, "获取 group offset 失败: "+err.Error(), 500)
		return
	}

	desc, err := admin.DescribeConsumerGroups([]string{group})
	if err != nil {
		http.Error(w, "DescribeConsumerGroups 失败: "+err.Error(), 500)
		return
	}

	results := []map[string]interface{}{}
	for _, d := range desc {
		for _, m := range d.Members {
			assign, _ := m.GetMemberAssignment()
			if assign == nil {
				continue
			}
			for t, partitions := range assign.Topics {
				if topic != "" && t != topic {
					continue
				}
				for _, p := range partitions {
					block := offsets.GetBlock(t, p)
					latest, _ := client.GetOffset(t, p, sarama.OffsetNewest)

					var lag int64
					if block == nil || block.Offset < 0 {
						lag = latest // 未提交 offset
					} else {
						lag = latest - block.Offset
					}

					results = append(results, map[string]interface{}{
						"group":     group,
						"topic":     t,
						"client_id": m.ClientId,
						"host":      strings.TrimPrefix(m.ClientHost, "/"),
						"partition": p,
						"lag":       lag,
					})
				}
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(results)
}

