package server

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"time"

	"easyrpc/codec"
	"easyrpc/common"
	"easyrpc/transport"
)

// RPCServer RPC服务器
type RPCServer struct {
	config     *common.RPCConfig
	transport  transport.Transport
	codec      *codec.RPCCodec
	handler    *RPCHandler
	serverCtx  context.Context
	cancelFunc context.CancelFunc
	wg         sync.WaitGroup
}

// NewRPCServer 创建RPC服务器
func NewRPCServer(config *common.RPCConfig) (*RPCServer, error) {
	// 创建编解码器
	rpcCodec, err := codec.NewRPCCodec(config.Serialization, config.EnableCompression)
	if err != nil {
		return nil, fmt.Errorf("failed to create RPC codec: %w", err)
	}

	// 创建传输层
	tcpTransport := transport.NewTCPTransport(config.Address, rpcCodec)

	// 创建处理器
	handler := NewRPCHandler(rpcCodec)
	tcpTransport.SetHandler(handler)

	// 创建上下文
	ctx, cancel := context.WithCancel(context.Background())

	return &RPCServer{
		config:     config,
		transport:  tcpTransport,
		codec:      rpcCodec,
		handler:    handler,
		serverCtx:  ctx,
		cancelFunc: cancel,
	}, nil
}

// RegisterService 注册服务
func (s *RPCServer) RegisterService(serviceName string, serviceImpl interface{}) error {
	return s.handler.RegisterService(serviceName, serviceImpl)
}

// Start 启动服务器
func (s *RPCServer) Start() error {
	fmt.Printf("Starting RPC server on %s...\n", s.config.Address)

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.transport.ListenAndServe(); err != nil {
			fmt.Printf("Server error: %v\n", err)
		}
	}()

	return nil
}

// Stop 停止服务器
func (s *RPCServer) Stop() error {
	fmt.Println("Stopping RPC server...")

	// 取消上下文
	s.cancelFunc()

	// 关闭传输层
	if err := s.transport.Shutdown(); err != nil {
		return fmt.Errorf("failed to shutdown transport: %w", err)
	}

	// 等待所有goroutine完成
	s.wg.Wait()

	fmt.Println("RPC server stopped")
	return nil
}

// RPCHandler RPC请求处理器
type RPCHandler struct {
	codec    *codec.RPCCodec
	services map[string]interface{}
	methods  map[string]map[string]reflect.Method
	mutex    sync.RWMutex
}

// NewRPCHandler 创建RPC处理器
func NewRPCHandler(codec *codec.RPCCodec) *RPCHandler {
	return &RPCHandler{
		codec:    codec,
		services: make(map[string]interface{}),
		methods:  make(map[string]map[string]reflect.Method),
	}
}

// RegisterService 注册服务
func (h *RPCHandler) RegisterService(serviceName string, serviceImpl interface{}) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	// 检查服务是否已注册
	if _, exists := h.services[serviceName]; exists {
		return fmt.Errorf("service %s already registered", serviceName)
	}

	// 检查serviceImpl是否为nil
	if serviceImpl == nil {
		return fmt.Errorf("service implementation cannot be nil")
	}

	// 反射获取服务信息
	serviceType := reflect.TypeOf(serviceImpl)

	// 检查是否为指针类型
	if serviceType.Kind() != reflect.Ptr {
		return fmt.Errorf("service implementation must be a pointer")
	}

	// 获取服务的方法
	methods := make(map[string]reflect.Method)
	for i := 0; i < serviceType.NumMethod(); i++ {
		method := serviceType.Method(i)
		methodName := method.Name

		// 跳过非导出方法
		if !method.IsExported() {
			continue
		}

		// 检查方法签名：必须是 func (s *Service) Method(args...) (result, error)
		methodType := method.Type
		if methodType.NumOut() != 2 {
			continue // 必须返回两个值
		}

		// 检查第二个返回值是否为error类型
		errorType := reflect.TypeOf((*error)(nil)).Elem()
		if !methodType.Out(1).Implements(errorType) {
			continue
		}

		methods[methodName] = method
	}

	if len(methods) == 0 {
		return fmt.Errorf("no valid methods found in service %s", serviceName)
	}

	// 注册服务
	h.services[serviceName] = serviceImpl
	h.methods[serviceName] = methods

	fmt.Printf("Registered service %s with %d methods\n", serviceName, len(methods))
	return nil
}

// HandleRequest 处理RPC请求
func (h *RPCHandler) HandleRequest(conn transport.Connection, req *common.RPCRequest) (*common.RPCResponse, error) {
	// 设置连接超时
	tcpConn, ok := conn.(*transport.TCPConnection)
	if ok {
		tcpConn.SetDeadline(30 * time.Second)
	}

	// 查找服务
	h.mutex.RLock()
	service, serviceExists := h.services[req.ServiceName]
	methods, methodsExists := h.methods[req.ServiceName]
	method, methodExists := methods[req.MethodName]
	h.mutex.RUnlock()

	if !serviceExists || !methodsExists || !methodExists {
		return common.NewRPCResponse(req.ID, nil, common.ErrServiceNotFound), nil
	}

	// 准备方法调用
	methodType := method.Type
	numIn := methodType.NumIn()

	// 验证参数数量
	if len(req.Args) != numIn-1 { // 减去receiver
		err := fmt.Errorf("expected %d arguments, got %d", numIn-1, len(req.Args))
		return common.NewRPCResponse(req.ID, nil, err), nil
	}

	// 准备参数
	args := make([]reflect.Value, numIn)
	args[0] = reflect.ValueOf(service) // receiver

	// 转换参数类型
	for i := 1; i < numIn; i++ {
		argType := methodType.In(i)
		argValue := req.Args[i-1]

		if argValue == nil {
			// 处理nil值
			if argType.Kind() == reflect.Ptr || argType.Kind() == reflect.Interface || argType.Kind() == reflect.Slice {
				args[i] = reflect.Zero(argType)
			} else {
				err := fmt.Errorf("cannot pass nil to non-pointer parameter of type %s", argType)
				return common.NewRPCResponse(req.ID, nil, err), nil
			}
		} else {
			// 类型转换
			val := reflect.ValueOf(argValue)
			if val.Type().ConvertibleTo(argType) {
				args[i] = val.Convert(argType)
			} else {
				// 尝试通过JSON进行类型转换
				if converted, err := convertArgument(argValue, argType); err == nil {
					args[i] = converted
				} else {
					err := fmt.Errorf("cannot convert %v to %v: %v", val.Type(), argType, err)
					return common.NewRPCResponse(req.ID, nil, err), nil
				}
			}
		}
	}

	// 调用方法
	startTime := time.Now()
	results := method.Func.Call(args)
	duration := time.Since(startTime)

	// 处理返回值
	if len(results) != 2 {
		err := fmt.Errorf("method should return (result, error), got %d values", len(results))
		return common.NewRPCResponse(req.ID, nil, err), nil
	}

	// 获取结果和错误
	result := results[0].Interface()
	errValue := results[1]

	// 检查是否有错误
	if !errValue.IsNil() {
		err, ok := errValue.Interface().(error)
		if !ok {
			err = fmt.Errorf("method returned non-error type as second return value")
		}
		return common.NewRPCResponse(req.ID, nil, err), nil
	}

	// 添加执行时间到响应
	resp := common.NewRPCResponse(req.ID, result, nil)
	if resp.Metadata == nil {
		resp.Metadata = make(map[string]string)
	}
	resp.Metadata["execution_time"] = duration.String()

	return resp, nil
}

// GetServices 获取已注册的服务列表
func (h *RPCHandler) GetServices() map[string][]string {
	h.mutex.RLock()
	defer h.mutex.RUnlock()

	services := make(map[string][]string)
	for serviceName, methods := range h.methods {
		methodNames := make([]string, 0, len(methods))
		for methodName := range methods {
			methodNames = append(methodNames, methodName)
		}
		services[serviceName] = methodNames
	}

	return services
}

// GetServiceMethods 获取指定服务的方法列表
func (h *RPCHandler) GetServiceMethods(serviceName string) []string {
	h.mutex.RLock()
	defer h.mutex.RUnlock()

	methods, exists := h.methods[serviceName]
	if !exists {
		return nil
	}

	methodNames := make([]string, 0, len(methods))
	for methodName := range methods {
		methodNames = append(methodNames, methodName)
	}

	return methodNames
}

// IsServiceRegistered 检查服务是否已注册
func (h *RPCHandler) IsServiceRegistered(serviceName string) bool {
	h.mutex.RLock()
	defer h.mutex.RUnlock()

	_, exists := h.services[serviceName]
	return exists
}

// UnregisterService 注销服务
func (h *RPCHandler) UnregisterService(serviceName string) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if _, exists := h.services[serviceName]; !exists {
		return fmt.Errorf("service %s not found", serviceName)
	}

	delete(h.services, serviceName)
	delete(h.methods, serviceName)

	fmt.Printf("Unregistered service %s\n", serviceName)
	return nil
}

// ServiceRegistry 服务注册中心接口
type ServiceRegistry interface {
	Register(instance *common.ServiceInstance) error
	Deregister(instanceID string) error
	GetInstances(serviceName string) ([]*common.ServiceInstance, error)
	Watch(serviceName string) (<-chan []*common.ServiceInstance, error)
}

// LocalServiceRegistry 本地服务注册中心
type LocalServiceRegistry struct {
	instances map[string]map[string]*common.ServiceInstance // serviceName -> instanceID -> instance
	mutex     sync.RWMutex
}

// NewLocalServiceRegistry 创建本地服务注册中心
func NewLocalServiceRegistry() *LocalServiceRegistry {
	return &LocalServiceRegistry{
		instances: make(map[string]map[string]*common.ServiceInstance),
	}
}

// Register 注册服务实例
func (r *LocalServiceRegistry) Register(instance *common.ServiceInstance) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if r.instances[instance.ServiceName] == nil {
		r.instances[instance.ServiceName] = make(map[string]*common.ServiceInstance)
	}

	// 设置健康状态和最后活跃时间
	instance.Healthy = true
	instance.LastSeen = time.Now().Unix()

	r.instances[instance.ServiceName][instance.ID] = instance
	fmt.Printf("Registered service instance: %s/%s at %s\n",
		instance.ServiceName, instance.ID, instance.GetAddress())

	return nil
}

// Deregister 注销服务实例
func (r *LocalServiceRegistry) Deregister(instanceID string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	// 查找并删除实例
	for serviceName, instances := range r.instances {
		if _, exists := instances[instanceID]; exists {
			delete(instances, instanceID)
			fmt.Printf("Deregistered service instance: %s/%s\n", serviceName, instanceID)
			return nil
		}
	}

	return fmt.Errorf("instance %s not found", instanceID)
}

// GetInstances 获取服务实例列表
func (r *LocalServiceRegistry) GetInstances(serviceName string) ([]*common.ServiceInstance, error) {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	instances, exists := r.instances[serviceName]
	if !exists {
		return []*common.ServiceInstance{}, nil
	}

	// 返回健康实例
	result := make([]*common.ServiceInstance, 0)
	for _, instance := range instances {
		if instance.IsHealthy() {
			result = append(result, instance)
		}
	}

	return result, nil
}

// Watch 监听服务变化（简单实现，定期检查）
func (r *LocalServiceRegistry) Watch(serviceName string) (<-chan []*common.ServiceInstance, error) {
	ch := make(chan []*common.ServiceInstance, 10)

	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			instances, _ := r.GetInstances(serviceName)
			select {
			case ch <- instances:
			default:
				// 防止阻塞
			}
		}
	}()

	return ch, nil
}

// HealthCheck 健康检查
func (r *LocalServiceRegistry) HealthCheck() {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	for serviceName, instances := range r.instances {
		for instanceID, instance := range instances {
			if !instance.IsHealthy() {
				// 删除不健康的实例
				delete(instances, instanceID)
				fmt.Printf("Removed unhealthy instance: %s/%s\n", serviceName, instanceID)
			}
		}

		// 如果服务没有实例了，删除该服务
		if len(instances) == 0 {
			delete(r.instances, serviceName)
		}
	}
}

// convertArgument 转换参数类型，支持JSON序列化/反序列化
func convertArgument(arg interface{}, targetType reflect.Type) (reflect.Value, error) {
	if arg == nil {
		return reflect.Zero(targetType), nil
	}

	argValue := reflect.ValueOf(arg)
	argType := argValue.Type()

	// 如果类型完全匹配
	if argType == targetType {
		return argValue, nil
	}

	// 如果可以转换
	if argValue.Type().ConvertibleTo(targetType) {
		return argValue.Convert(targetType), nil
	}

	// 如果可以赋值
	if argValue.Type().AssignableTo(targetType) {
		return argValue, nil
	}

	// 对于结构体或指针类型，尝试JSON序列化/反序列化
	if targetType.Kind() == reflect.Ptr || targetType.Kind() == reflect.Struct {
		// 序列化为JSON
		jsonData, err := json.Marshal(arg)
		if err != nil {
			return reflect.Value{}, fmt.Errorf("failed to marshal argument: %w", err)
		}

		// 创建目标类型的新实例
		var targetValue reflect.Value
		if targetType.Kind() == reflect.Ptr {
			targetValue = reflect.New(targetType.Elem())
		} else {
			targetValue = reflect.New(targetType)
		}

		// 反序列化
		err = json.Unmarshal(jsonData, targetValue.Interface())
		if err != nil {
			return reflect.Value{}, fmt.Errorf("failed to unmarshal to target type: %w", err)
		}

		// 如果目标类型不是指针，返回解引用后的值
		if targetType.Kind() != reflect.Ptr {
			targetValue = targetValue.Elem()
		}

		return targetValue, nil
	}

	// 如果都无法转换，返回错误
	return reflect.Value{}, fmt.Errorf("cannot convert %v to %v", argType, targetType)
}
