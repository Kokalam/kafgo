package broker

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strconv"
)

// client request type
const PRODUCE byte = 0x01
const FETCH byte = 0x02
const METADATA byte = 0x03
const CREATE_TOPIC byte = 0x04

// broker response type
const PRODUCE_RESPONSE byte = 0x11
const FETCH_RESPONSE byte = 0x12
const ERROR_RESPONSE byte = 0x13

const REQUEST_TYPE_BYTE_SIZE = 1
const TOPIC_LENGTH_BYTE_SIZE = 2
const REPLICATION_FACTOR_BYTE_SIZE = 2
const PARTION_ID_BYTE_SIZE = 4
const MESSAGE_LENGTH_BYTE_SIZE = 4
const NUM_PARTITION_BYTE_SIZE = 4
const MESSAGE_COUNT_BYTE_SIZE = 4
const OFFSET_BYTE_SIZE = 8
const MAX_BYTE_BYTE_SIZE = 4

func EncodeProduceRequest(topic string, partition int, message []byte) bytes.Buffer {
	buffer := bytes.NewBuffer(make([]byte, REQUEST_TYPE_BYTE_SIZE+TOPIC_LENGTH_BYTE_SIZE+len([]byte(topic))+PARTION_ID_BYTE_SIZE+MESSAGE_LENGTH_BYTE_SIZE+len(message)))
	buffer.WriteByte(PRODUCE)
	buffer.Write(binary.LittleEndian.AppendUint16(make([]byte, TOPIC_LENGTH_BYTE_SIZE), uint16(len(topic))))
	buffer.WriteString(topic)
	buffer.Write(binary.LittleEndian.AppendUint32(make([]byte, PARTION_ID_BYTE_SIZE), uint32(partition)))
	buffer.Write(binary.LittleEndian.AppendUint32(make([]byte, MESSAGE_LENGTH_BYTE_SIZE), uint32(len(message))))
	buffer.Write(message)

	return *buffer
}

func EncodeFetchRequest(topic string, partition int, offset int64, maxByteSize int32) bytes.Buffer {
	buffer := bytes.NewBuffer(make([]byte, REQUEST_TYPE_BYTE_SIZE+TOPIC_LENGTH_BYTE_SIZE+len([]byte(topic))+PARTION_ID_BYTE_SIZE+OFFSET_BYTE_SIZE+MAX_BYTE_BYTE_SIZE))
	buffer.WriteByte(FETCH)
	buffer.Write(binary.LittleEndian.AppendUint16(make([]byte, TOPIC_LENGTH_BYTE_SIZE), uint16(len(topic))))
	buffer.WriteString(topic)
	buffer.Write(binary.LittleEndian.AppendUint32(make([]byte, PARTION_ID_BYTE_SIZE), uint32(partition)))
	buffer.Write(binary.LittleEndian.AppendUint64(make([]byte, MESSAGE_LENGTH_BYTE_SIZE), uint64(offset)))
	buffer.Write(binary.LittleEndian.AppendUint32(make([]byte, MAX_BYTE_BYTE_SIZE), uint32(maxByteSize)))

	return *buffer
}

func EncodeMetadataRequest() bytes.Buffer {
	buffer := bytes.NewBuffer(make([]byte, REQUEST_TYPE_BYTE_SIZE))
	buffer.WriteByte(METADATA)

	return *buffer
}

func EncodeCreateTopicRequest(topic string, numPartition int, replicationFactor int16) bytes.Buffer {
	buffer := bytes.NewBuffer(make([]byte, REQUEST_TYPE_BYTE_SIZE+TOPIC_LENGTH_BYTE_SIZE+len([]byte(topic))+NUM_PARTITION_BYTE_SIZE+REPLICATION_FACTOR_BYTE_SIZE))
	buffer.WriteByte(CREATE_TOPIC)
	buffer.Write(binary.LittleEndian.AppendUint16(make([]byte, TOPIC_LENGTH_BYTE_SIZE), uint16(len(topic))))
	buffer.WriteString(topic)
	buffer.Write(binary.LittleEndian.AppendUint32(make([]byte, NUM_PARTITION_BYTE_SIZE), uint32(numPartition)))
	buffer.Write(binary.LittleEndian.AppendUint16(make([]byte, REPLICATION_FACTOR_BYTE_SIZE), uint16(replicationFactor)))

	return *buffer
}

func DecodeProduceResponse(byteBuffer bytes.Buffer) (int64, error) {
	method, err := byteBuffer.ReadByte()
	if err != nil {
		return -1, err
	}
	if method != PRODUCE_RESPONSE {
		return -1, errors.New("Invalid method response")
	}
	offsetBytes := make([]byte, OFFSET_BYTE_SIZE)
	n, err := byteBuffer.Read(offsetBytes)
	if err != nil {
		return -1, err
	}
	if n != OFFSET_BYTE_SIZE {
		return -1, errors.New("Invalid number of bytes for offset")
	}
	offset := binary.LittleEndian.Uint64(offsetBytes)
	return int64(offset), nil
}

func DecodeFetchResponse(byteBuffer bytes.Buffer) ([]bytes.Buffer, error) {
	method, err := byteBuffer.ReadByte()
	if err != nil {
		return []bytes.Buffer{}, err
	}
	if method != FETCH_RESPONSE {
		return []bytes.Buffer{}, errors.New("Invalid method response")
	}
	messageCountBytes := make([]byte, MESSAGE_COUNT_BYTE_SIZE)
	n, err := byteBuffer.Read(messageCountBytes)
	if err != nil {
		return []bytes.Buffer{}, err
	}
	if n != MESSAGE_COUNT_BYTE_SIZE {
		return []bytes.Buffer{}, errors.New("Invalid number of bytes for message count")
	}
	messageCount := binary.LittleEndian.Uint32(messageCountBytes)
	var messages []bytes.Buffer
	for i := range messageCount {
		messageSizeBytes := make([]byte, MESSAGE_LENGTH_BYTE_SIZE)
		n, err := byteBuffer.Read(messageSizeBytes)
		if err != nil {
			return []bytes.Buffer{}, err
		}
		if n != MESSAGE_COUNT_BYTE_SIZE {
			return []bytes.Buffer{}, errors.New("Invalid number of bytes for message length")
		}
		messageSize := binary.LittleEndian.Uint32(messageCountBytes)
		message := make([]byte, messageSize)
		n, err = byteBuffer.Read(message)
		if err != nil {
			return []bytes.Buffer{}, err
		}
		if n != int(messageSize) {
			return []bytes.Buffer{}, errors.New("Invalid number of bytes for message " + strconv.Itoa(int(i)))
		}
		messages = append(messages, *bytes.NewBuffer(message))
	}
	return messages, nil
}

func EncodeErrorResponse(message []byte) bytes.Buffer {
	buffer := bytes.NewBuffer(make([]byte, REQUEST_TYPE_BYTE_SIZE+MESSAGE_LENGTH_BYTE_SIZE+len(message)))
	buffer.WriteByte(ERROR_RESPONSE)
	buffer.Write(binary.LittleEndian.AppendUint32(make([]byte, MESSAGE_LENGTH_BYTE_SIZE), uint32(len(message))))
	buffer.Write(message)

	return *buffer
}

func DecodeMetadataResponse(byteBuffer bytes.Buffer) (MetadataResponse, error)

func EncodeReplicateRequest(topic string, partition int, offset int64, message []byte) bytes.Buffer

func EncodeTopicNotification(topic string) bytes.Buffer
