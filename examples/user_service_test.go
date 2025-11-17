package examples

import (
	"easyrpc/client"
	"easyrpc/common"
	"easyrpc/failover"
	"easyrpc/server"
	"fmt"
	"log"
	"sync"
	"testing"
	"time"
)

// RunUserServerExample 运行用户服务示例
func RunUserServerExample() {
	fmt.Println("=== EasyRPC User Service Example ===")

	// 1. 启动服务器
	config := common.DefaultRPCConfig()
	config.Address = ":8080"

	rpcServer, err := server.NewRPCServer(config)
	if err != nil {
		log.Fatalf("Failed to create RPC server: %v", err)
	}

	// 注册用户服务
	userService := NewUserService()
	err = rpcServer.RegisterService("UserService", userService)
	if err != nil {
		log.Fatalf("Failed to register UserService: %v", err)
	}

	// 启动服务器
	go func() {
		if err := rpcServer.Start(); err != nil {
			log.Printf("Server error: %v", err)
		}
	}()

	// 等待服务器启动
	time.Sleep(1 * time.Second)

	// 2. 创建客户端
	clientConfig := common.DefaultRPCConfig()
	clientConfig.Timeout = 10 * time.Second
	clientConfig.MaxRetries = 3

	// 创建服务发现
	discovery := client.NewLocalServiceDiscovery()

	// 添加服务实例
	instance := &common.ServiceInstance{
		ID:          "user-service-1",
		ServiceName: "UserService",
		Host:        "localhost",
		Port:        8080,
		Weight:      1,
		Healthy:     true,
		LastSeen:    time.Now().Unix(),
	}
	discovery.AddInstance(instance)

	rpcClient, err := client.NewRPCClient(clientConfig, discovery)
	if err != nil {
		log.Fatalf("Failed to create RPC client: %v", err)
	}

	// 3. 创建服务代理, go中不支持动态创建代理对象，像grpc这样的框架是通过代码生成的方式注入代理对象的
	userServiceProxy := NewUserServiceProxy(rpcClient)

	// 4. 测试服务调用
	testUserService(userServiceProxy)

	// 5. 展示监控信息
	rpcClient.GetMonitor().PrintStats()

	// 6. 关闭客户端
	rpcClient.Close()
	rpcServer.Stop()
}

// RunFailoverExample 运行容错示例
func RunFailoverExample() {
	fmt.Println("\n=== EasyRPC Failover Example ===")

	// 启动多个服务器实例
	ports := []int{8081, 8082, 8083}
	servers := make([]*server.RPCServer, len(ports))

	for i, port := range ports {
		config := common.DefaultRPCConfig()
		config.Address = fmt.Sprintf(":%d", port)

		rpcServer, err := server.NewRPCServer(config)
		if err != nil {
			log.Printf("Failed to create RPC server on port %d: %v", port, err)
			continue
		}

		userService := NewUserService()
		err = rpcServer.RegisterService("UserService", userService)
		if err != nil {
			log.Printf("Failed to register UserService on port %d: %v", port, err)
			continue
		}

		go func(s *server.RPCServer) {
			if err := s.Start(); err != nil {
				log.Printf("Server error: %v", err)
			}
		}(rpcServer)

		servers[i] = rpcServer
		time.Sleep(500 * time.Millisecond) // 错开启动时间
	}

	// 等待所有服务器启动
	time.Sleep(2 * time.Second)

	// 创建带容错的客户端
	config := common.DefaultRPCConfig()
	config.Timeout = 5 * time.Second

	// 创建服务发现并添加多个实例
	discovery := client.NewLocalServiceDiscovery()
	for i, port := range ports {
		instance := &common.ServiceInstance{
			ID:          fmt.Sprintf("user-service-%d", i+1),
			ServiceName: "UserService",
			Host:        "localhost",
			Port:        port,
			Weight:      1,
			Healthy:     true,
			LastSeen:    time.Now().Unix(),
		}
		discovery.AddInstance(instance)
	}

	// 创建负载均衡器
	loadBalancer := failover.NewWeightedLoadBalancer()

	// 创建容错策略
	policy := failover.NewFailoverPolicy("composite", 3, 10*time.Second)

	// 创建客户端
	rpcClient, err := client.NewRPCClient(config, discovery)
	if err != nil {
		log.Fatalf("Failed to create RPC client: %v", err)
	}

	// 创建带容错的客户端包装器
	failoverClient := failover.NewFailoverClient(rpcClient, policy, loadBalancer)

	// 测试容错功能
	testFailoverClient(failoverClient)

	// 关闭所有资源
	rpcClient.Close()
	for _, s := range servers {
		if s != nil {
			s.Stop()
		}
	}
}

// testUserService 测试用户服务
func testUserService(userService *UserServiceProxy) {
	fmt.Println("\n--- Testing UserService ---")

	// 创建用户
	user := &User{
		Name:  "Alice",
		Email: "alice@example.com",
		Age:   25,
	}

	fmt.Printf("Creating user: %+v\n", user)
	createdUser, err := userService.CreateUser(user)
	if err != nil {
		fmt.Printf("Failed to create user: %v\n", err)
		return
	}
	fmt.Printf("Created user: %+v\n", createdUser)

	// 获取用户
	fmt.Printf("Getting user: %d\n", createdUser.ID)
	retrievedUser, err := userService.GetUser(createdUser.ID)
	if err != nil {
		fmt.Printf("Failed to get user: %v\n", err)
		return
	}
	fmt.Printf("Retrieved user: %+v\n", retrievedUser)

	// 更新用户
	updatedUser := &User{
		ID:    createdUser.ID,
		Name:  "Alice Smith",
		Email: "alice.smith@example.com",
		Age:   26,
	}

	fmt.Printf("Updating user: %+v\n", updatedUser)
	modifiedUser, err := userService.UpdateUser(updatedUser)
	if err != nil {
		fmt.Printf("Failed to update user: %v\n", err)
		return
	}
	fmt.Printf("Updated user: %+v\n", modifiedUser)

	// 创建更多用户
	for i := 2; i <= 5; i++ {
		testUser := &User{
			Name:  fmt.Sprintf("User%d", i),
			Email: fmt.Sprintf("user%d@example.com", i),
			Age:   20 + i,
		}
		userService.CreateUser(testUser)
	}

	// 列出所有用户
	fmt.Println("Listing all users:")
	users, err := userService.ListUsers()
	if err != nil {
		fmt.Printf("Failed to list users: %v\n", err)
		return
	}

	for i, u := range users {
		fmt.Printf("  %d. %+v\n", i+1, u)
	}

	// 删除用户
	fmt.Printf("Deleting user: %d\n", createdUser.ID)
	deleted, err := userService.DeleteUser(createdUser.ID)
	if err != nil {
		fmt.Printf("Failed to delete user: %v\n", err)
		return
	}
	fmt.Printf("Successfully deleted user: %d (deleted: %v)\n", createdUser.ID, deleted)

	// 再次列出用户
	fmt.Println("Users after deletion:")
	users, err = userService.ListUsers()
	if err != nil {
		fmt.Printf("Failed to list users: %v\n", err)
		return
	}

	fmt.Printf("Total users: %d\n", len(users))
}

// testFailoverClient 测试容错客户端
func testFailoverClient(client *failover.FailoverClient) {
	fmt.Println("\n--- Testing Failover Client ---")

	// 执行多个并发调用
	var wg sync.WaitGroup
	numCalls := 20

	for i := 0; i < numCalls; i++ {
		wg.Add(1)
		go func(callID int) {
			defer wg.Done()

			user := &User{
				Name:  fmt.Sprintf("TestUser%d", callID),
				Email: fmt.Sprintf("test%d@example.com", callID),
				Age:   20 + callID,
			}

			start := time.Now()
			result, err := client.Call(nil, "UserService", "CreateUser", user)
			duration := time.Since(start)

			if err != nil {
				fmt.Printf("Call %d failed: %v (duration: %v)\n", callID, err, duration)
			} else {
				if createdUser, ok := result.(*User); ok {
					fmt.Printf("Call %d success: Created user ID %d (duration: %v)\n",
						callID, createdUser.ID, duration)
				} else {
					fmt.Printf("Call %d success but unexpected result type: %T\n", callID, result)
				}
			}
		}(i)
	}

	wg.Wait()

	// 测试熔断器状态
	policy := client.Policy()
	if policy != nil && policy.CircuitBreaker != nil {
		cbPolicy := policy.CircuitBreaker
		fmt.Printf("\nCircuit Breaker State: %s\n", cbPolicy.GetState())
		counts := cbPolicy.GetCounts()
		fmt.Printf("Counts: Requests=%d, Successes=%d, Failures=%d\n",
			counts.Requests, counts.TotalSuccesses, counts.TotalFailures)
	}
}

// RunPerformanceTest 运行性能测试
func RunPerformanceTest() {
	fmt.Println("\n=== EasyRPC Performance Test ===")

	// 启动服务器
	config := common.DefaultRPCConfig()
	config.Address = ":8090"
	config.WorkerPoolSize = 200

	rpcServer, err := server.NewRPCServer(config)
	if err != nil {
		log.Fatalf("Failed to create RPC server: %v", err)
	}

	userService := NewUserService()
	err = rpcServer.RegisterService("UserService", userService)
	if err != nil {
		log.Fatalf("Failed to register UserService: %v", err)
	}

	go func() {
		if err := rpcServer.Start(); err != nil {
			log.Printf("Server error: %v", err)
		}
	}()

	time.Sleep(1 * time.Second)

	// 创建客户端
	clientConfig := common.DefaultRPCConfig()
	clientConfig.Timeout = 30 * time.Second

	discovery := client.NewLocalServiceDiscovery()
	instance := &common.ServiceInstance{
		ID:          "user-service-perf",
		ServiceName: "UserService",
		Host:        "localhost",
		Port:        8090,
		Weight:      1,
		Healthy:     true,
		LastSeen:    time.Now().Unix(),
	}
	discovery.AddInstance(instance)

	rpcClient, err := client.NewRPCClient(clientConfig, discovery)
	if err != nil {
		log.Fatalf("Failed to create RPC client: %v", err)
	}

	// 性能测试参数
	numGoroutines := 50
	callsPerGoroutine := 100
	totalCalls := numGoroutines * callsPerGoroutine

	fmt.Printf("Running performance test: %d goroutines, %d calls each (total: %d calls)\n",
		numGoroutines, callsPerGoroutine, totalCalls)

	var wg sync.WaitGroup
	startTime := time.Now()

	// 启动并发调用
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()

			for j := 0; j < callsPerGoroutine; j++ {
				user := &User{
					Name:  fmt.Sprintf("PerfUser%d_%d", goroutineID, j),
					Email: fmt.Sprintf("perf%d_%d@example.com", goroutineID, j),
					Age:   20 + j%10,
				}

				_, err := rpcClient.Call(nil, "UserService", "CreateUser", user)
				if err != nil {
					fmt.Printf("Goroutine %d call %d failed: %v\n", goroutineID, j, err)
				}
			}
		}(i)
	}

	wg.Wait()
	duration := time.Since(startTime)

	// 计算性能指标
	qps := float64(totalCalls) / duration.Seconds()
	avgLatency := duration / time.Duration(totalCalls)

	fmt.Printf("\nPerformance Test Results:\n")
	fmt.Printf("  Total Calls: %d\n", totalCalls)
	fmt.Printf("  Duration: %v\n", duration)
	fmt.Printf("  QPS: %.2f\n", qps)
	fmt.Printf("  Average Latency: %v\n", avgLatency)

	// 打印监控统计
	rpcClient.GetMonitor().PrintStats()

	// 关闭客户端
	rpcClient.Close()
	rpcServer.Stop()
}

func TestRunUserServerExample(t *testing.T) {
	// 运行修复后的用户服务示例
	RunUserServerExample()

	// 等待一段时间以观察输出
	time.Sleep(1 * time.Second)
	log.Println("=== Fixed User Service Example Completed ===")
}
