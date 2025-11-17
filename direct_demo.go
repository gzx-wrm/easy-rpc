package main

import (
	"fmt"
	"log"
	"time"

	"easyrpc/client"
	"easyrpc/common"
	"easyrpc/server"
)

// MathService 数学服务实现
type MathService struct{}

func (s *MathService) Add(a, b int) (int, error) {
	return a + b, nil
}

func (s *MathService) Subtract(a, b int) (int, error) {
	return a - b, nil
}

func (s *MathService) Multiply(a, b int) (int, error) {
	return a * b, nil
}

func (s *MathService) Divide(a, b int) (int, error) {
	if b == 0 {
		return 0, fmt.Errorf("division by zero")
	}
	return a / b, nil
}

func main() {
	fmt.Println("=== EasyRPC Direct Call Test ===")

	// 1. 启动服务器
	fmt.Println("Starting EasyRPC server...")
	startServer()

	// 等待服务器启动
	time.Sleep(2 * time.Second)

	// 2. 测试直接RPC调用
	fmt.Println("Testing direct EasyRPC calls...")
	testDirectCalls()

	fmt.Println("\n=== EasyRPC Direct Test Completed ===")
}

func startServer() {
	config := common.DefaultRPCConfig()
	config.Address = ":8080"

	rpcServer, err := server.NewRPCServer(config)
	if err != nil {
		log.Fatalf("Failed to create RPC server: %v", err)
	}

	// 注册数学服务
	mathService := &MathService{}
	err = rpcServer.RegisterService("MathService", mathService)
	if err != nil {
		log.Fatalf("Failed to register MathService: %v", err)
	}

	fmt.Println("🚀 EasyRPC Server started on :8080")

	if err := rpcServer.Start(); err != nil {
		log.Printf("Server error: %v", err)
	}
}

func testDirectCalls() {
	config := common.DefaultRPCConfig()
	config.Timeout = 10 * time.Second

	// 创建服务发现
	discovery := client.NewLocalServiceDiscovery()
	instance := &common.ServiceInstance{
		ID:          "math-service-1",
		ServiceName: "MathService",
		Host:        "localhost",
		Port:        8080,
		Weight:      1,
		Healthy:     true,
		LastSeen:    time.Now().Unix(),
	}
	discovery.AddInstance(instance)

	// 创建客户端
	rpcClient, err := client.NewRPCClient(config, discovery)
	if err != nil {
		log.Fatalf("Failed to create RPC client: %v", err)
	}
	defer rpcClient.Close()

	fmt.Println("📡 Connected to EasyRPC server")

	// 测试直接RPC调用
	testDirectMathCalls(rpcClient)

	// 打印监控统计
	fmt.Println("\n--- Performance Statistics ---")
	rpcClient.GetMonitor().PrintStats()
}

func testDirectMathCalls(rpcClient *client.RPCClient) {
	fmt.Println("\n--- Testing Direct RPC Calls ---")

	// 测试加法
	result, err := rpcClient.Call(nil, "MathService", "Add", 10, 5)
	if err != nil {
		fmt.Printf("❌ Add failed: %v\n", err)
		return
	}
	fmt.Printf("✅ 10 + 5 = %.0f\n", result.(float64))

	// 测试减法
	result, err = rpcClient.Call(nil, "MathService", "Subtract", 10, 3)
	if err != nil {
		fmt.Printf("❌ Subtract failed: %v\n", err)
		return
	}
	fmt.Printf("✅ 10 - 3 = %.0f\n", result.(float64))

	// 测试乘法
	result, err = rpcClient.Call(nil, "MathService", "Multiply", 6, 7)
	if err != nil {
		fmt.Printf("❌ Multiply failed: %v\n", err)
		return
	}
	fmt.Printf("✅ 6 * 7 = %.0f\n", result.(float64))

	// 测试除法
	result, err = rpcClient.Call(nil, "MathService", "Divide", 20, 4)
	if err != nil {
		fmt.Printf("❌ Divide failed: %v\n", err)
		return
	}
	fmt.Printf("✅ 20 / 4 = %.0f\n", result.(float64))

	// 测试除法错误
	_, err = rpcClient.Call(nil, "MathService", "Divide", 10, 0)
	if err != nil {
		fmt.Printf("✅ 10 / 0 correctly returned error: %v\n", err)
	}

	// 测试多次调用以触发监控
	fmt.Println("\n--- Testing Multiple Calls for Statistics ---")
	for i := 0; i < 10; i++ {
		_, err = rpcClient.Call(nil, "MathService", "Add", i, i+1)
		if err != nil {
			fmt.Printf("❌ Call %d failed: %v\n", i, err)
		}
	}
	fmt.Println("✅ Multiple calls completed")
}
