package client

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"time"

	"easyrpc/codec"
	"easyrpc/common"
	"easyrpc/transport"
)

// RPCClient RPC客户端
type RPCClient struct {
	config       *common.RPCConfig
	transport    transport.Transport
	codec        *codec.RPCCodec
	pool         *transport.ClientPool
	serviceCache map[string][]*common.ServiceInstance
	cacheMutex   sync.RWMutex
	registry     ServiceDiscovery
	monitor      *ClientMonitor
}

// ServiceDiscovery 服务发现接口
type ServiceDiscovery interface {
	GetInstances(serviceName string) ([]*common.ServiceInstance, error)
	Watch(serviceName string) (<-chan []*common.ServiceInstance, error)
}

// NewRPCClient 创建RPC客户端
func NewRPCClient(config *common.RPCConfig, registry ServiceDiscovery) (*RPCClient, error) {
	// 创建编解码器
	rpcCodec, err := codec.NewRPCCodec(config.Serialization, config.EnableCompression)
	if err != nil {
		return nil, fmt.Errorf("failed to create RPC codec: %w", err)
	}

	// 创建传输层
	tcpTransport := transport.NewTCPTransport("", rpcCodec)

	// 创建连接池
	pool := transport.NewClientPool(rpcCodec, 10, 5*time.Minute)

	// 创建监控
	monitor := NewClientMonitor()

	return &RPCClient{
		config:       config,
		transport:    tcpTransport,
		codec:        rpcCodec,
		pool:         pool,
		serviceCache: make(map[string][]*common.ServiceInstance),
		registry:     registry,
		monitor:      monitor,
	}, nil
}

// Call 调用远程方法
func (c *RPCClient) Call(ctx context.Context, serviceName, methodName string, args ...interface{}) (interface{}, error) {
	startTime := time.Now()

	// 获取服务实例
	instance, err := c.selectInstance(serviceName)
	if err != nil {
		return nil, fmt.Errorf("failed to select service instance: %w", err)
	}

	// 创建请求
	request := common.NewRPCRequest(serviceName, methodName, args)
	request.Metadata["client"] = "easyrpc-go"
	request.Metadata["version"] = "1.0"

	// 执行调用
	result, err := c.doCall(ctx, instance, request)

	// 记录监控指标
	duration := time.Since(startTime)
	c.monitor.RecordCall(serviceName, methodName, duration, err)

	return result, err
}

// CallAsync 异步调用
func (c *RPCClient) CallAsync(ctx context.Context, serviceName, methodName string, args ...interface{}) <-chan CallResult {
	resultChan := make(chan CallResult, 1)

	go func() {
		result, err := c.Call(ctx, serviceName, methodName, args...)
		resultChan <- CallResult{
			Result: result,
			Error:  err,
		}
		close(resultChan)
	}()

	return resultChan
}

// CallResult 调用结果
type CallResult struct {
	Result interface{}
	Error  error
}

// doCall 执行实际的RPC调用
func (c *RPCClient) doCall(ctx context.Context, instance *common.ServiceInstance, request *common.RPCRequest) (interface{}, error) {
	// 创建连接
	conn, err := c.pool.Get(instance.GetAddress())
	if err != nil {
		return nil, fmt.Errorf("failed to get connection: %w", err)
	}
	defer c.pool.Put(instance.GetAddress(), conn)

	// 设置超时
	if c.config.Timeout > 0 {
		// TODO: 实现连接超时设置
	}

	// 发送请求
	if err := conn.Send(request); err != nil {
		return nil, fmt.Errorf("failed to send request: %w", err)
	}

	// 接收响应
	response, err := conn.Receive()
	if err != nil {
		return nil, fmt.Errorf("failed to receive response: %w", err)
	}

	// 检查响应ID
	if response.ID != request.ID {
		return nil, fmt.Errorf("response ID mismatch: expected %s, got %s", request.ID, response.ID)
	}

	// 处理响应错误
	if !response.IsSuccess() {
		return nil, response.GetError()
	}

	return response.Result, nil
}

// selectInstance 选择服务实例
func (c *RPCClient) selectInstance(serviceName string) (*common.ServiceInstance, error) {
	// 尝试从缓存获取
	instances := c.getInstancesFromCache(serviceName)

	if len(instances) == 0 {
		// 从服务发现获取
		var err error
		instances, err = c.registry.GetInstances(serviceName)
		if err != nil {
			return nil, fmt.Errorf("failed to get service instances: %w", err)
		}

		// 更新缓存
		c.updateCache(serviceName, instances)
	}

	if len(instances) == 0 {
		return nil, fmt.Errorf("no available instances for service %s", serviceName)
	}

	// 简单轮询选择
	return instances[rand.Intn(len(instances))], nil
}

// getInstancesFromCache 从缓存获取服务实例
func (c *RPCClient) getInstancesFromCache(serviceName string) []*common.ServiceInstance {
	c.cacheMutex.RLock()
	defer c.cacheMutex.RUnlock()

	instances := make([]*common.ServiceInstance, len(c.serviceCache[serviceName]))
	copy(instances, c.serviceCache[serviceName])

	return instances
}

// updateCache 更新缓存
func (c *RPCClient) updateCache(serviceName string, instances []*common.ServiceInstance) {
	c.cacheMutex.Lock()
	defer c.cacheMutex.Unlock()

	c.serviceCache[serviceName] = instances
}

// Close 关闭客户端
func (c *RPCClient) Close() error {
	if c.pool != nil {
		c.pool.Close()
	}
	return nil
}

// GetMonitor 获取监控对象
func (c *RPCClient) GetMonitor() *ClientMonitor {
	return c.monitor
}

// Proxy 创建服务代理
func (c *RPCClient) Proxy(serviceName string, serviceInterface interface{}) error {
	// 获取目标接口的类型
	targetType := reflect.TypeOf(serviceInterface)
	if targetType.Kind() != reflect.Ptr {
		return fmt.Errorf("serviceInterface must be a pointer to interface")
	}

	interfaceType := targetType.Elem()
	if interfaceType.Kind() != reflect.Interface {
		return fmt.Errorf("serviceInterface must point to an interface")
	}

	// 由于Go的类型系统限制，我们需要创建一个struct来动态实现接口
	// 这里我们创建一个通用的代理实现
	proxy := &GenericProxy{
		client:      c,
		serviceName: serviceName,
	}

	// 将代理赋值给接口
	proxyValue := reflect.ValueOf(proxy)
	convertedProxy := proxyValue.Convert(interfaceType)
	reflect.ValueOf(serviceInterface).Elem().Set(convertedProxy)

	return nil
}

// GenericProxy 通用代理，可以处理任何接口的方法调用
type GenericProxy struct {
	client      *RPCClient
	serviceName string
}

// convertResult 转换结果类型，支持JSON序列化/反序列化
func (c *RPCClient) convertResult(result interface{}, targetType reflect.Type) (reflect.Value, error) {
	if result == nil {
		return reflect.Zero(targetType), nil
	}

	// 尝试直接转换
	resultValue := reflect.ValueOf(result)
	if resultValue.Type().ConvertibleTo(targetType) {
		return resultValue.Convert(targetType), nil
	}

	if resultValue.Type().AssignableTo(targetType) {
		return resultValue, nil
	}

	// 对于结构体或指针类型，尝试JSON序列化/反序列化
	if targetType.Kind() == reflect.Ptr || targetType.Kind() == reflect.Struct {
		// 序列化为JSON
		jsonData, err := json.Marshal(result)
		if err != nil {
			return reflect.Value{}, fmt.Errorf("failed to marshal result: %w", err)
		}

		// 创建目标类型的新实例
		targetValue := reflect.New(targetType)
		if targetType.Kind() != reflect.Ptr {
			targetValue = targetValue.Elem()
		}

		// 反序列化
		err = json.Unmarshal(jsonData, targetValue.Interface())
		if err != nil {
			return reflect.Value{}, fmt.Errorf("failed to unmarshal to target type: %w", err)
		}

		return targetValue, nil
	}

	// 如果都无法转换，返回原始值
	return reflect.ValueOf(result), nil
}

// ClientMonitor 客户端监控
type ClientMonitor struct {
	mutex sync.RWMutex
	stats map[string]*ServiceStats
}

// ServiceStats 服务统计信息
type ServiceStats struct {
	ServiceName    string
	MethodStats    map[string]*MethodStats
	TotalCalls     int64
	TotalErrors    int64
	AverageLatency time.Duration
	TotalLatency   time.Duration
}

// MethodStats 方法统计信息
type MethodStats struct {
	MethodName   string
	CallCount    int64
	ErrorCount   int64
	TotalLatency time.Duration
	MinLatency   time.Duration
	MaxLatency   time.Duration
	AvgLatency   time.Duration
}

// NewClientMonitor 创建客户端监控
func NewClientMonitor() *ClientMonitor {
	return &ClientMonitor{
		stats: make(map[string]*ServiceStats),
	}
}

// RecordCall 记录调用统计
func (m *ClientMonitor) RecordCall(serviceName, methodName string, latency time.Duration, err error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	// 获取或创建服务统计
	serviceStats, exists := m.stats[serviceName]
	if !exists {
		serviceStats = &ServiceStats{
			ServiceName: serviceName,
			MethodStats: make(map[string]*MethodStats),
		}
		m.stats[serviceName] = serviceStats
	}

	// 获取或创建方法统计
	methodStats, exists := serviceStats.MethodStats[methodName]
	if !exists {
		methodStats = &MethodStats{
			MethodName: methodName,
			MinLatency: latency,
			MaxLatency: latency,
		}
		serviceStats.MethodStats[methodName] = methodStats
	}

	// 更新统计信息
	serviceStats.TotalCalls++
	serviceStats.TotalLatency += latency
	serviceStats.AverageLatency = serviceStats.TotalLatency / time.Duration(serviceStats.TotalCalls)

	if err != nil {
		serviceStats.TotalErrors++
		methodStats.ErrorCount++
	}

	methodStats.CallCount++
	methodStats.TotalLatency += latency
	methodStats.AvgLatency = methodStats.TotalLatency / time.Duration(methodStats.CallCount)

	if latency < methodStats.MinLatency {
		methodStats.MinLatency = latency
	}
	if latency > methodStats.MaxLatency {
		methodStats.MaxLatency = latency
	}
}

// GetStats 获取统计信息
func (m *ClientMonitor) GetStats() map[string]*ServiceStats {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	stats := make(map[string]*ServiceStats)
	for k, v := range m.stats {
		statsCopy := *v
		statsCopy.MethodStats = make(map[string]*MethodStats)
		for mk, mv := range v.MethodStats {
			methodCopy := *mv
			statsCopy.MethodStats[mk] = &methodCopy
		}
		stats[k] = &statsCopy
	}

	return stats
}

// GetServiceStats 获取指定服务的统计信息
func (m *ClientMonitor) GetServiceStats(serviceName string) *ServiceStats {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	serviceStats, exists := m.stats[serviceName]
	if !exists {
		return nil
	}

	statsCopy := *serviceStats
	statsCopy.MethodStats = make(map[string]*MethodStats)
	for mk, mv := range serviceStats.MethodStats {
		methodCopy := *mv
		statsCopy.MethodStats[mk] = &methodCopy
	}

	return &statsCopy
}

// Reset 重置统计信息
func (m *ClientMonitor) Reset() {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.stats = make(map[string]*ServiceStats)
}

// PrintStats 打印统计信息
func (m *ClientMonitor) PrintStats() {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	fmt.Println("\n=== Client RPC Call Statistics ===")
	for serviceName, serviceStats := range m.stats {
		fmt.Printf("\nService: %s\n", serviceName)
		fmt.Printf("  Total Calls: %d\n", serviceStats.TotalCalls)
		fmt.Printf("  Total Errors: %d\n", serviceStats.TotalErrors)
		fmt.Printf("  Average Latency: %v\n", serviceStats.AverageLatency)

		for methodName, methodStats := range serviceStats.MethodStats {
			fmt.Printf("  Method: %s\n", methodName)
			fmt.Printf("    Calls: %d\n", methodStats.CallCount)
			fmt.Printf("    Errors: %d\n", methodStats.ErrorCount)
			fmt.Printf("    Avg Latency: %v\n", methodStats.AvgLatency)
			fmt.Printf("    Min Latency: %v\n", methodStats.MinLatency)
			fmt.Printf("    Max Latency: %v\n", methodStats.MaxLatency)
		}
	}
	fmt.Println("================================")
}

// LocalServiceDiscovery 本地服务发现实现
type LocalServiceDiscovery struct {
	instances map[string][]*common.ServiceInstance
	mutex     sync.RWMutex
}

// NewLocalServiceDiscovery 创建本地服务发现
func NewLocalServiceDiscovery() *LocalServiceDiscovery {
	return &LocalServiceDiscovery{
		instances: make(map[string][]*common.ServiceInstance),
	}
}

// GetInstances 获取服务实例
func (d *LocalServiceDiscovery) GetInstances(serviceName string) ([]*common.ServiceInstance, error) {
	d.mutex.RLock()
	defer d.mutex.RUnlock()

	instances, exists := d.instances[serviceName]
	if !exists {
		return []*common.ServiceInstance{}, nil
	}

	// 返回健康实例的副本
	result := make([]*common.ServiceInstance, 0)
	for _, instance := range instances {
		if instance.IsHealthy() {
			instanceCopy := *instance
			result = append(result, &instanceCopy)
		}
	}

	return result, nil
}

// Watch 监听服务变化（简单实现）
func (d *LocalServiceDiscovery) Watch(serviceName string) (<-chan []*common.ServiceInstance, error) {
	ch := make(chan []*common.ServiceInstance, 10)

	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			instances, _ := d.GetInstances(serviceName)
			select {
			case ch <- instances:
			default:
				// 防止阻塞
			}
		}
	}()

	return ch, nil
}

// AddInstance 添加服务实例
func (d *LocalServiceDiscovery) AddInstance(instance *common.ServiceInstance) {
	d.mutex.Lock()
	defer d.mutex.Unlock()

	if d.instances[instance.ServiceName] == nil {
		d.instances[instance.ServiceName] = make([]*common.ServiceInstance, 0)
	}

	d.instances[instance.ServiceName] = append(d.instances[instance.ServiceName], instance)
}

// RemoveInstance 移除服务实例
func (d *LocalServiceDiscovery) RemoveInstance(serviceName, instanceID string) {
	d.mutex.Lock()
	defer d.mutex.Unlock()

	instances := d.instances[serviceName]
	for i, instance := range instances {
		if instance.ID == instanceID {
			d.instances[serviceName] = append(instances[:i], instances[i+1:]...)
			break
		}
	}
}
