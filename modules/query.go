package modules

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"net/http"
	"strings"
	"time"
    "sync/atomic"
)

// 全局并发限制
var (
	maxConcurrentQueries = 20
	querySemaphore       = make(chan struct{}, maxConcurrentQueries)
)
// 熔断保护
var kafkaUnavailable atomic.Bool

type QueryParams struct {
	Cluster   string `json:"cluster"`
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	StartTime string `json:"start_time"`
	EndTime   string `json:"end_time"`
	Keyword   string `json:"keyword"`
	Page      int    `json:"page"`
	PageSize  int    `json:"page_size"`
}

type KafkaResult struct {
	Offset int64  `json:"offset"`
	Time   string `json:"time"`
	Value  string `json:"value"`
}

type QueryResponse struct {
	Total   int           `json:"total"`
	Results []KafkaResult `json:"results"`
}

func HandleClusters(w http.ResponseWriter, r *http.Request) {
    names := []string{}
    for name := range Clusters {
        names = append(names, name)
    }
	w.Header().Set("Content-Type", "application/json")
    json.NewEncoder(w).Encode(names)
}

func HandleQuery(w http.ResponseWriter, r *http.Request) {
	// 熔断检查
	if kafkaUnavailable.Load() {
		http.Error(w, "kafka temporarily unavailable", 503)
		return
	}

	// 并发限制
	select {
	case querySemaphore <- struct{}{}:
		defer func() { <-querySemaphore }()
	default:
		http.Error(w, "too many concurrent queries", 429)
		return
	}


	defer func() {
		if err := recover(); err != nil {
			http.Error(w, fmt.Sprintf("panic: %v", err), 500)
		}
	}()

	var req QueryParams
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", 400)
		return
	}

	Brokers, ok := Clusters[req.Cluster]
	if !ok {
		http.Error(w, "invalid cluster", 400)
		return
	}

	startTime, err := time.Parse("2006-01-02 15:04:05", req.StartTime)
	if err != nil {
		http.Error(w, "invalid start time", 400)
		return
	}

	endTime, err := time.Parse("2006-01-02 15:04:05", req.EndTime)
	if err != nil {
		http.Error(w, "invalid end time", 400)
		return
	}

	startMs := startTime.UnixMilli()
	endMs := endTime.UnixMilli()

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": strings.Join(Brokers, ","),
		"group.id":          fmt.Sprintf("query-%d", time.Now().UnixNano()),
		"enable.auto.commit": false,
		"auto.offset.reset":  "earliest",
		"session.timeout.ms": 6000,
		"max.poll.interval.ms": 300000,
	})
	if err != nil {
		kafkaUnavailable.Store(true)
		http.Error(w, err.Error(), 500)
		return
	}
	defer consumer.Close()

	// 获取分区
	md, err := consumer.GetMetadata(&req.Topic, false, 5000)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	var partitions []int32

	if req.Partition == -1 {
		for _, t := range md.Topics {
			if t.Topic == req.Topic {
				for _, p := range t.Partitions {
					partitions = append(partitions, p.ID)
				}
			}
		}
	} else {
		partitions = []int32{int32(req.Partition)}
	}

	if len(partitions) == 0 {
		http.Error(w, "no partitions", 404)
		return
	}

	// 查询每个分区的时间起始 offset
	var topicPartitions []kafka.TopicPartition

	for _, p := range partitions {

		tp := kafka.TopicPartition{
			Topic:     &req.Topic,
			Partition: p,
			Offset:    kafka.Offset(startMs),
		}

		offsets, err := consumer.OffsetsForTimes([]kafka.TopicPartition{tp}, 5000)
		if err == nil && len(offsets) > 0 && offsets[0].Offset >= 0 {
			topicPartitions = append(topicPartitions, offsets[0])
		}
	}

	if len(topicPartitions) == 0 {
		http.Error(w, "no valid start offsets", 404)
		return
	}

	if err := consumer.Assign(topicPartitions); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}


	startIndex := (req.Page - 1) * req.PageSize
	endIndex := startIndex + req.PageSize

	var results []KafkaResult
	count := 0

	for {
		select {
		case <-ctx.Done():
			goto RESPONSE
		default:
		}

		// 使用 Poll 替代 ReadMessage
		ev := consumer.Poll(100)
		if ev == nil {
			continue
		}

		switch e := ev.(type) {

		case *kafka.Message:

			ts := e.Timestamp.UnixMilli()
			if ts < startMs || ts > endMs {
				continue
			}

			value := string(e.Value)

			if req.Keyword == "" || strings.Contains(value, req.Keyword) {

				if count >= startIndex && count < endIndex {

					results = append(results, KafkaResult{
						Offset: int64(e.TopicPartition.Offset),
						Time:   e.Timestamp.Format("2006-01-02 15:04:05"),
						Value:  value,
					})
				}

				count++

				if count >= endIndex {
					goto RESPONSE
				}
			}

		case kafka.Error:
			// 可以记录日志
			continue
		}
	}

	RESPONSE:

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(QueryResponse{
		Total:   count,
		Results: results,
	})

}

