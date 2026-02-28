GCC 9.4

export CGO_ENABLED=1

yum install librdkafka-devel

go build -o confluent-kafka-go main.go
