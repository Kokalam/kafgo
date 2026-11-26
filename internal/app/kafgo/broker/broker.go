package broker

type BrokerInfo struct {
	Id   int64
	Host string
	Port int32
}

func (b *BrokerInfo) Equals(other *BrokerInfo) bool {
	if b == other {
		return true
	}
	return b.Id == other.Id
}

type TopicInfo struct {
	Name       string
	Partitions []PartitionInfo
}

type PartitionInfo struct {
	Id       int64
	Leader   int64
	Replicas []int64
}

type MetadataResponse struct {
	brokers []BrokerInfo
	topics  []TopicInfo
}
