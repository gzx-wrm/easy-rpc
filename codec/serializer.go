package codec

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"

	"easyrpc/common"
	"github.com/golang/protobuf/proto"
)

// Serializer 序列化接口
type Serializer interface {
	Serialize(data interface{}) ([]byte, error)
	Deserialize(data []byte, v interface{}) error
	GetType() string
}

// JsonSerializer JSON序列化器
type JsonSerializer struct{}

// Serialize JSON序列化
func (j *JsonSerializer) Serialize(data interface{}) ([]byte, error) {
	if data == nil {
		return nil, nil
	}
	return json.Marshal(data)
}

// Deserialize JSON反序列化
func (j *JsonSerializer) Deserialize(data []byte, v interface{}) error {
	if len(data) == 0 {
		return nil
	}
	return json.Unmarshal(data, v)
}

// GetType 获取序列化器类型
func (j *JsonSerializer) GetType() string {
	return "json"
}

// ProtobufSerializer Protobuf序列化器
type ProtobufSerializer struct{}

// Serialize Protobuf序列化
func (p *ProtobufSerializer) Serialize(data interface{}) ([]byte, error) {
	if data == nil {
		return nil, nil
	}

	msg, ok := data.(proto.Message)
	if !ok {
		return nil, errors.New("data is not a protobuf message")
	}

	return proto.Marshal(msg)
}

// Deserialize Protobuf反序列化
func (p *ProtobufSerializer) Deserialize(data []byte, v interface{}) error {
	if len(data) == 0 {
		return nil
	}

	msg, ok := v.(proto.Message)
	if !ok {
		return errors.New("target is not a protobuf message")
	}

	return proto.Unmarshal(data, msg)
}

// GetType 获取序列化器类型
func (p *ProtobufSerializer) GetType() string {
	return "protobuf"
}

// Codec 编解码器，支持序列化和压缩
type Codec struct {
	serializer  Serializer
	compression bool
}

// NewCodec 创建新的编解码器
func NewCodec(serializerType string, compression bool) (*Codec, error) {
	var serializer Serializer

	switch serializerType {
	case "json":
		serializer = &JsonSerializer{}
	case "protobuf":
		serializer = &ProtobufSerializer{}
	default:
		return nil, fmt.Errorf("unsupported serializer type: %s", serializerType)
	}

	return &Codec{
		serializer:  serializer,
		compression: compression,
	}, nil
}

// Encode 编码数据
func (c *Codec) Encode(data interface{}) ([]byte, error) {
	// 序列化
	serialized, err := c.serializer.Serialize(data)
	if err != nil {
		return nil, fmt.Errorf("serialization failed: %w", err)
	}

	// 压缩
	if c.compression && len(serialized) > 0 {
		compressed, err := compress(serialized)
		if err != nil {
			return nil, fmt.Errorf("compression failed: %w", err)
		}
		serialized = compressed
	}

	return serialized, nil
}

// Decode 解码数据
func (c *Codec) Decode(data []byte, v interface{}) error {
	if len(data) == 0 {
		return nil
	}

	// 解压
	if c.compression {
		decompressed, err := decompress(data)
		if err != nil {
			return fmt.Errorf("decompression failed: %w", err)
		}
		data = decompressed
	}

	// 反序列化
	err := c.serializer.Deserialize(data, v)
	if err != nil {
		return fmt.Errorf("deserialization failed: %w", err)
	}

	return nil
}

// compress gzip压缩
func compress(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)

	if _, err := gz.Write(data); err != nil {
		return nil, err
	}

	if err := gz.Close(); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

// decompress gzip解压
func decompress(data []byte) ([]byte, error) {
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	return io.ReadAll(reader)
}

// GetSerializer 获取序列化器
func (c *Codec) GetSerializer() Serializer {
	return c.serializer
}

// RPCCodec RPC专用编解码器
type RPCCodec struct {
	*Codec
}

// NewRPCCodec 创建RPC编解码器
func NewRPCCodec(serializerType string, compression bool) (*RPCCodec, error) {
	codec, err := NewCodec(serializerType, compression)
	if err != nil {
		return nil, err
	}

	return &RPCCodec{Codec: codec}, nil
}

// EncodeRequest 编码RPC请求
func (r *RPCCodec) EncodeRequest(req *common.RPCRequest) ([]byte, error) {
	return r.Encode(req)
}

// DecodeRequest 解码RPC请求
func (r *RPCCodec) DecodeRequest(data []byte) (*common.RPCRequest, error) {
	var req common.RPCRequest
	err := r.Decode(data, &req)
	if err != nil {
		return nil, err
	}
	return &req, nil
}

// EncodeResponse 编码RPC响应
func (r *RPCCodec) EncodeResponse(resp *common.RPCResponse) ([]byte, error) {
	return r.Encode(resp)
}

// DecodeResponse 解码RPC响应
func (r *RPCCodec) DecodeResponse(data []byte) (*common.RPCResponse, error) {
	var resp common.RPCResponse
	err := r.Decode(data, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

// DynamicSerializer 动态序列化器，支持多种类型
type DynamicSerializer struct {
	serializerType string
}

// NewDynamicSerializer 创建动态序列化器
func NewDynamicSerializer(serializerType string) *DynamicSerializer {
	return &DynamicSerializer{
		serializerType: serializerType,
	}
}

// SerializeToString 序列化为字符串
func (d *DynamicSerializer) SerializeToString(data interface{}) (string, error) {
	var result string

	switch d.serializerType {
	case "json":
		bytes, err := json.Marshal(data)
		if err != nil {
			return "", err
		}
		result = string(bytes)
	default:
		return "", fmt.Errorf("unsupported serializer type: %s", d.serializerType)
	}

	return result, nil
}

// DeserializeFromString 从字符串反序列化
func (d *DynamicSerializer) DeserializeFromString(data string, v interface{}) error {
	switch d.serializerType {
	case "json":
		return json.Unmarshal([]byte(data), v)
	default:
		return fmt.Errorf("unsupported serializer type: %s", d.serializerType)
	}
}

// ValidateType 验证类型匹配
func ValidateType(expected interface{}, actual interface{}) bool {
	if expected == nil || actual == nil {
		return false
	}

	expectedType := reflect.TypeOf(expected)
	actualType := reflect.TypeOf(actual)

	// 处理指针类型
	if expectedType.Kind() == reflect.Ptr {
		expectedType = expectedType.Elem()
	}
	if actualType.Kind() == reflect.Ptr {
		actualType = actualType.Elem()
	}

	return expectedType.AssignableTo(actualType) || expectedType == actualType
}

// ConvertArgs 转换参数类型
func ConvertArgs(targetTypes []reflect.Type, args []interface{}) ([]reflect.Value, error) {
	if len(targetTypes) != len(args) {
		return nil, errors.New("parameter count mismatch")
	}

	convertedArgs := make([]reflect.Value, len(args))
	for i, targetType := range targetTypes {
		arg := args[i]

		// 处理nil值
		if arg == nil {
			if targetType.Kind() == reflect.Ptr {
				convertedArgs[i] = reflect.Zero(targetType)
			} else {
				return nil, fmt.Errorf("cannot assign nil to non-pointer type %s", targetType)
			}
			continue
		}

		argValue := reflect.ValueOf(arg)
		argType := argValue.Type()

		// 如果类型完全匹配
		if argType == targetType {
			convertedArgs[i] = argValue
			continue
		}

		// 尝试类型转换
		if argValue.Type().ConvertibleTo(targetType) {
			convertedArgs[i] = argValue.Convert(targetType)
			continue
		}

		return nil, fmt.Errorf("cannot convert %v to %v", argType, targetType)
	}

	return convertedArgs, nil
}
