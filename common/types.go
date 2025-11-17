package common

import (
	"errors"
	"fmt"
	"reflect"
	"time"
)

// RPC错误定义
var (
	ErrServiceNotFound    = errors.New("service not found")
	ErrMethodNotFound     = errors.New("method not found")
	ErrInvalidRequest     = errors.New("invalid request")
	ErrInvalidResponse    = errors.New("invalid response")
	ErrNetworkError       = errors.New("network error")
	ErrSerializationError = errors.New("serialization error")
	ErrTimeout            = errors.New("request timeout")
)

// RPCRequest RPC请求结构
type RPCRequest struct {
	ID          string            `json:"id"`          // 请求唯一ID
	ServiceName string            `json:"serviceName"` // 服务名称
	MethodName  string            `json:"methodName"`  // 方法名称
	Args        []interface{}     `json:"args"`        // 参数列表
	ArgTypes    []string          `json:"argTypes"`    // 参数类型名称
	Metadata    map[string]string `json:"metadata"`    // 元数据
	Timestamp   int64             `json:"timestamp"`   // 请求时间戳
}

// RPCResponse RPC响应结构
type RPCResponse struct {
	ID        string            `json:"id"`        // 对应的请求ID
	Result    interface{}       `json:"result"`    // 返回结果
	Error     string            `json:"error"`     // 错误信息
	Metadata  map[string]string `json:"metadata"`  // 元数据
	Timestamp int64             `json:"timestamp"` // 响应时间戳
}

// ServiceInstance 服务实例信息
type ServiceInstance struct {
	ID          string            `json:"id"`          // 实例唯一ID
	ServiceName string            `json:"serviceName"` // 服务名称
	Host        string            `json:"host"`        // 主机地址
	Port        int               `json:"port"`        // 端口号
	Weight      int               `json:"weight"`      // 权重
	Tags        map[string]string `json:"tags"`        // 标签
	Metadata    map[string]string `json:"metadata"`    // 元数据
	Healthy     bool              `json:"healthy"`     // 健康状态
	LastSeen    int64             `json:"lastSeen"`    // 最后活跃时间
}

// IsHealthy 检查服务实例是否健康
func (s *ServiceInstance) IsHealthy() bool {
	// 如果超过30秒没有收到心跳，认为不健康
	return s.Healthy && (time.Now().Unix()-s.LastSeen) < 30
}

// GetAddress 获取服务地址
func (s *ServiceInstance) GetAddress() string {
	return fmt.Sprintf("%s:%d", s.Host, s.Port)
}

// ServiceMethod 服务方法信息
type ServiceMethod struct {
	Name       string         `json:"name"`
	ArgTypes   []reflect.Type `json:"-"`
	ReturnType reflect.Type   `json:"-"`
	Method     reflect.Method `json:"-"`
}

// MethodInfo 方法信息，用于反射调用
type MethodInfo struct {
	Service interface{}
	Method  reflect.Method
}

// RPCConfig RPC配置
type RPCConfig struct {
	Network           string        `json:"network"`           // 网络类型 tcp/udp
	Address           string        `json:"address"`           // 监听地址
	Timeout           time.Duration `json:"timeout"`           // 超时时间
	MaxRetries        int           `json:"maxRetries"`        // 最大重试次数
	RetryInterval     time.Duration `json:"retryInterval"`     // 重试间隔
	Serialization     string        `json:"serialization"`     // 序列化方式
	EnableCompression bool          `json:"enableCompression"` // 是否启用压缩
	MaxPacketSize     int           `json:"maxPacketSize"`     // 最大数据包大小
	WorkerPoolSize    int           `json:"workerPoolSize"`    // 工作池大小
}

// DefaultRPCConfig 默认配置
func DefaultRPCConfig() *RPCConfig {
	return &RPCConfig{
		Network:           "tcp",
		Address:           ":8080",
		Timeout:           30 * time.Second,
		MaxRetries:        3,
		RetryInterval:     1 * time.Second,
		Serialization:     "json",
		EnableCompression: false,
		MaxPacketSize:     4 * 1024 * 1024, // 4MB
		WorkerPoolSize:    100,
	}
}

// NewRPCRequest 创建新的RPC请求
func NewRPCRequest(serviceName, methodName string, args []interface{}) *RPCRequest {
	return &RPCRequest{
		ID:          generateRequestID(),
		ServiceName: serviceName,
		MethodName:  methodName,
		Args:        args,
		ArgTypes:    getArgTypes(args),
		Metadata:    make(map[string]string),
		Timestamp:   time.Now().Unix(),
	}
}

// NewRPCResponse 创建新的RPC响应
func NewRPCResponse(requestID string, result interface{}, err error) *RPCResponse {
	resp := &RPCResponse{
		ID:        requestID,
		Metadata:  make(map[string]string),
		Timestamp: time.Now().Unix(),
	}

	if err != nil {
		resp.Error = err.Error()
	} else {
		resp.Result = result
	}

	return resp
}

// IsSuccess 检查响应是否成功
func (r *RPCResponse) IsSuccess() bool {
	return r.Error == ""
}

// GetError 获取响应错误
func (r *RPCResponse) GetError() error {
	if r.Error == "" {
		return nil
	}
	return fmt.Errorf("RPC Error: %s", r.Error)
}

// getArgTypes 获取参数类型名称
func getArgTypes(args []interface{}) []string {
	types := make([]string, len(args))
	for i, arg := range args {
		if arg != nil {
			types[i] = reflect.TypeOf(arg).String()
		} else {
			types[i] = "nil"
		}
	}
	return types
}

// generateRequestID 生成请求ID
func generateRequestID() string {
	return fmt.Sprintf("%d", time.Now().UnixNano())
}
