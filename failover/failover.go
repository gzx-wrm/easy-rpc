package failover

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"easyrpc/common"
)

// FailoverStrategy 容错策略接口
type FailoverStrategy interface {
	Execute(ctx context.Context, operation func() (interface{}, error)) (interface{}, error)
}

// RetryStrategy 重试策略
type RetryStrategy struct {
	maxRetries    int
	retryInterval time.Duration
	backoffFactor float64
	maxBackoff    time.Duration
}

// NewRetryStrategy 创建重试策略
func NewRetryStrategy(maxRetries int, retryInterval time.Duration) *RetryStrategy {
	return &RetryStrategy{
		maxRetries:    maxRetries,
		retryInterval: retryInterval,
		backoffFactor: 2.0,
		maxBackoff:    30 * time.Second,
	}
}

// Execute 执行操作
func (r *RetryStrategy) Execute(ctx context.Context, operation func() (interface{}, error)) (interface{}, error) {
	var lastErr error

	for attempt := 0; attempt <= r.maxRetries; attempt++ {
		// 检查上下文是否取消
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}

		// 执行操作
		result, err := operation()
		if err == nil {
			return result, nil
		}

		lastErr = err

		// 如果是最后一次尝试，直接返回错误
		if attempt == r.maxRetries {
			break
		}

		// 计算退避时间
		backoff := time.Duration(float64(r.retryInterval) * math.Pow(r.backoffFactor, float64(attempt)))
		if backoff > r.maxBackoff {
			backoff = r.maxBackoff
		}

		// 等待重试
		select {
		case <-time.After(backoff):
			continue
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	return nil, fmt.Errorf("operation failed after %d attempts: %w", r.maxRetries+1, lastErr)
}

// CircuitBreakerStrategy 熔断器策略
type CircuitBreakerStrategy struct {
	name          string
	maxRequests   uint32
	interval      time.Duration
	timeout       time.Duration
	readyToTrip   func(counts Counts) bool
	onStateChange func(name string, from State, to State)
	mutex         sync.Mutex
	generator     *randomGenerator
	state         State
	generation    uint64
	counts        Counts
	expiry        time.Time
}

// State 熔断器状态
type State int32

const (
	StateClosed State = iota
	StateHalfOpen
	StateOpen
)

// String 返回状态的字符串表示
func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateHalfOpen:
		return "half-open"
	case StateOpen:
		return "open"
	default:
		return fmt.Sprintf("unknown state: %d", s)
	}
}

// Counts 计数器
type Counts struct {
	Requests             uint32
	TotalSuccesses       uint32
	TotalFailures        uint32
	ConsecutiveSuccesses uint32
	ConsecutiveFailures  uint32
}

func (c *Counts) onRequest() {
	c.Requests++
}

func (c *Counts) onSuccess() {
	c.TotalSuccesses++
	c.ConsecutiveSuccesses++
	c.ConsecutiveFailures = 0
}

func (c *Counts) onFailure() {
	c.TotalFailures++
	c.ConsecutiveFailures++
	c.ConsecutiveSuccesses = 0
}

func (c *Counts) clear() {
	c.Requests = 0
	c.TotalSuccesses = 0
	c.TotalFailures = 0
	c.ConsecutiveSuccesses = 0
	c.ConsecutiveFailures = 0
}

// randomGenerator 随机数生成器
type randomGenerator struct {
	rng func() uint32
}

func newRandomGenerator() *randomGenerator {
	return &randomGenerator{
		rng: func() uint32 {
			return uint32(time.Now().UnixNano())
		},
	}
}

// NewCircuitBreakerStrategy 创建熔断器策略
func NewCircuitBreakerStrategy(name string, maxRequests uint32, interval, timeout time.Duration) *CircuitBreakerStrategy {
	return &CircuitBreakerStrategy{
		name:        name,
		maxRequests: maxRequests,
		interval:    interval,
		timeout:     timeout,
		readyToTrip: defaultReadyToTrip,
		generator:   newRandomGenerator(),
		state:       StateClosed,
	}
}

// defaultReadyToTrip 默认的熔断触发条件
func defaultReadyToTrip(counts Counts) bool {
	return counts.Requests >= 5 && float64(counts.ConsecutiveFailures)/float64(counts.Requests) >= 0.6
}

// Execute 执行操作
func (cb *CircuitBreakerStrategy) Execute(ctx context.Context, operation func() (interface{}, error)) (interface{}, error) {
	generation, err := cb.beforeRequest()
	if err != nil {
		return nil, err
	}

	result, err := operation()
	cb.afterRequest(generation, err)

	return result, err
}

// beforeRequest 请求前检查
func (cb *CircuitBreakerStrategy) beforeRequest() (uint64, error) {
	cb.mutex.Lock()
	defer cb.mutex.Unlock()

	now := time.Now()
	state, generation := cb.currentState(now)

	if state == StateOpen {
		return generation, fmt.Errorf("circuit breaker %s is OPEN", cb.name)
	} else if state == StateHalfOpen && cb.counts.Requests >= cb.maxRequests {
		return generation, fmt.Errorf("circuit breaker %s is HALF_OPEN and max requests reached", cb.name)
	}

	cb.counts.onRequest()
	return generation, nil
}

// afterRequest 请求后处理
func (cb *CircuitBreakerStrategy) afterRequest(before uint64, err error) {
	cb.mutex.Lock()
	defer cb.mutex.Unlock()

	now := time.Now()
	state, generation := cb.currentState(now)
	if generation != before {
		return
	}

	if err != nil {
		cb.onFailure(state, now)
	} else {
		cb.onSuccess(state, now)
	}
}

// currentState 获取当前状态
func (cb *CircuitBreakerStrategy) currentState(now time.Time) (State, uint64) {
	switch cb.state {
	case StateClosed:
		if !cb.expiry.IsZero() && cb.expiry.Before(now) {
			cb.toNewGeneration(now)
		}
	case StateOpen:
		if cb.expiry.Before(now) {
			cb.setState(StateHalfOpen, now)
		}
	}
	return cb.state, cb.generation
}

// onSuccess 成功处理
func (cb *CircuitBreakerStrategy) onSuccess(state State, now time.Time) {
	cb.counts.onSuccess()

	switch state {
	case StateClosed:
		// 在Closed状态下，保持Closed
	case StateHalfOpen:
		if cb.counts.ConsecutiveSuccesses >= cb.maxRequests {
			cb.setState(StateClosed, now)
		}
	}
}

// onFailure 失败处理
func (cb *CircuitBreakerStrategy) onFailure(state State, now time.Time) {
	cb.counts.onFailure()

	switch state {
	case StateClosed:
		if cb.readyToTrip(cb.counts) {
			cb.setState(StateOpen, now)
		}
	case StateHalfOpen:
		cb.setState(StateOpen, now)
	}
}

// setState 设置状态
func (cb *CircuitBreakerStrategy) setState(state State, now time.Time) {
	if cb.state == state {
		return
	}

	prev := cb.state
	cb.state = state

	cb.toNewGeneration(now)

	if cb.onStateChange != nil {
		cb.onStateChange(cb.name, prev, state)
	}
}

// toNewGeneration 创建新的generation
func (cb *CircuitBreakerStrategy) toNewGeneration(now time.Time) {
	cb.generation++
	cb.counts.clear()

	var zero time.Time
	switch cb.state {
	case StateClosed:
		if cb.interval == 0 {
			cb.expiry = zero
		} else {
			cb.expiry = now.Add(cb.interval)
		}
	case StateOpen:
		cb.expiry = now.Add(cb.timeout)
	default: // StateHalfOpen
		cb.expiry = zero
	}
}

// GetState 获取熔断器状态
func (cb *CircuitBreakerStrategy) GetState() State {
	cb.mutex.Lock()
	defer cb.mutex.Unlock()

	now := time.Now()
	state, _ := cb.currentState(now)
	return state
}

// GetCounts 获取计数器
func (cb *CircuitBreakerStrategy) GetCounts() Counts {
	cb.mutex.Lock()
	defer cb.mutex.Unlock()

	return cb.counts
}

// CompositeStrategy 组合策略
type CompositeStrategy struct {
	strategies []FailoverStrategy
}

// NewCompositeStrategy 创建组合策略
func NewCompositeStrategy(strategies ...FailoverStrategy) *CompositeStrategy {
	return &CompositeStrategy{
		strategies: strategies,
	}
}

// GetPolicy 获取容错策略
func (p *FailoverPolicy) GetStrategy() FailoverStrategy {
	return p.Strategy
}

// GetCircuitBreaker 获取熔断器
func (p *FailoverPolicy) GetCircuitBreaker() *CircuitBreakerStrategy {
	return p.CircuitBreaker
}

// Execute 执行操作（依次尝试各个策略）
func (c *CompositeStrategy) Execute(ctx context.Context, operation func() (interface{}, error)) (interface{}, error) {
	var lastErr error

	for i, strategy := range c.strategies {
		result, err := strategy.Execute(ctx, operation)
		if err == nil {
			return result, nil
		}

		lastErr = fmt.Errorf("strategy %d failed: %w", i, err)
	}

	return nil, fmt.Errorf("all strategies failed: %w", lastErr)
}

// FailoverPolicy 容错策略
type FailoverPolicy struct {
	Strategy       FailoverStrategy
	Timeout        time.Duration
	MaxRetries     int
	CircuitBreaker *CircuitBreakerStrategy
}

// NewFailoverPolicy 创建容错策略
func NewFailoverPolicy(strategyType string, maxRetries int, timeout time.Duration) *FailoverPolicy {
	var strategy FailoverStrategy

	switch strategyType {
	case "retry":
		strategy = NewRetryStrategy(maxRetries, time.Second)
	case "circuit_breaker":
		strategy = NewCircuitBreakerStrategy("default", 5, time.Minute, time.Minute)
	case "composite":
		retryStrategy := NewRetryStrategy(maxRetries, time.Second)
		cbStrategy := NewCircuitBreakerStrategy("default", 5, time.Minute, time.Minute)
		strategy = NewCompositeStrategy(retryStrategy, cbStrategy)
	default:
		strategy = NewRetryStrategy(3, time.Second)
	}

	cb, _ := strategy.(*CircuitBreakerStrategy)
	if cb == nil {
		cb = NewCircuitBreakerStrategy("default", 5, time.Minute, time.Minute)
	}

	return &FailoverPolicy{
		Strategy:       strategy,
		Timeout:        timeout,
		MaxRetries:     maxRetries,
		CircuitBreaker: cb,
	}
}

// Execute 执行带容错的操作
func (p *FailoverPolicy) Execute(ctx context.Context, operation func() (interface{}, error)) (interface{}, error) {
	// 设置超时
	if p.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.Timeout)
		defer cancel()
	}

	// 执行容错策略
	return p.Strategy.Execute(ctx, operation)
}

// LoadBalancer 负载均衡器接口
type LoadBalancer interface {
	Select(instances []*common.ServiceInstance) *common.ServiceInstance
}

// RoundRobinLoadBalancer 轮询负载均衡器
type RoundRobinLoadBalancer struct {
	current int
	mutex   sync.Mutex
}

// NewRoundRobinLoadBalancer 创建轮询负载均衡器
func NewRoundRobinLoadBalancer() *RoundRobinLoadBalancer {
	return &RoundRobinLoadBalancer{
		current: 0,
	}
}

// Select 选择实例
func (lb *RoundRobinLoadBalancer) Select(instances []*common.ServiceInstance) *common.ServiceInstance {
	if len(instances) == 0 {
		return nil
	}

	lb.mutex.Lock()
	defer lb.mutex.Unlock()

	instance := instances[lb.current%len(instances)]
	lb.current++

	return instance
}

// WeightedLoadBalancer 权重负载均衡器
type WeightedLoadBalancer struct{}

// NewWeightedLoadBalancer 创建权重负载均衡器
func NewWeightedLoadBalancer() *WeightedLoadBalancer {
	return &WeightedLoadBalancer{}
}

// Select 选择实例
func (lb *WeightedLoadBalancer) Select(instances []*common.ServiceInstance) *common.ServiceInstance {
	if len(instances) == 0 {
		return nil
	}

	// 计算总权重
	totalWeight := 0
	for _, instance := range instances {
		if instance.IsHealthy() {
			totalWeight += instance.Weight
			if totalWeight == 0 {
				instance.Weight = 1
				totalWeight += instance.Weight
			}
		}
	}

	if totalWeight == 0 {
		// 如果没有权重，使用随机选择
		return instances[0]
	}

	// 随机选择
	target := time.Now().UnixNano() % int64(totalWeight)
	current := int64(0)

	for _, instance := range instances {
		if instance.IsHealthy() {
			current += int64(instance.Weight)
			if current > target {
				return instance
			}
		}
	}

	return instances[0]
}

// HealthyInstanceSelector 健康实例选择器
type HealthyInstanceSelector struct {
	loadBalancer LoadBalancer
}

// NewHealthyInstanceSelector 创建健康实例选择器
func NewHealthyInstanceSelector(loadBalancer LoadBalancer) *HealthyInstanceSelector {
	return &HealthyInstanceSelector{
		loadBalancer: loadBalancer,
	}
}

// Select 选择健康的实例
func (s *HealthyInstanceSelector) Select(instances []*common.ServiceInstance) *common.ServiceInstance {
	// 过滤健康的实例
	healthyInstances := make([]*common.ServiceInstance, 0)
	for _, instance := range instances {
		if instance.IsHealthy() {
			healthyInstances = append(healthyInstances, instance)
		}
	}

	if len(healthyInstances) == 0 {
		return nil
	}

	return s.loadBalancer.Select(healthyInstances)
}

// FailoverClient 带容错的客户端包装器
type FailoverClient struct {
	baseClient       RPCClientInterface
	policy           *FailoverPolicy
	loadBalancer     LoadBalancer
	instanceSelector *HealthyInstanceSelector
}

// RPCClientInterface RPC客户端接口
type RPCClientInterface interface {
	Call(ctx context.Context, serviceName, methodName string, args ...interface{}) (interface{}, error)
}

// NewFailoverClient 创建带容错的客户端
func NewFailoverClient(baseClient RPCClientInterface, policy *FailoverPolicy, loadBalancer LoadBalancer) *FailoverClient {
	instanceSelector := NewHealthyInstanceSelector(loadBalancer)

	return &FailoverClient{
		baseClient:       baseClient,
		policy:           policy,
		loadBalancer:     loadBalancer,
		instanceSelector: instanceSelector,
	}
}

// Call 带容错的调用
func (c *FailoverClient) Call(ctx context.Context, serviceName, methodName string, args ...interface{}) (interface{}, error) {
	// 创建操作函数
	operation := func() (interface{}, error) {
		return c.baseClient.Call(ctx, serviceName, methodName, args...)
	}

	// 执行容错策略
	return c.policy.Execute(ctx, operation)
}

// Policy 获取容错策略
func (c *FailoverClient) Policy() *FailoverPolicy {
	return c.policy
}
