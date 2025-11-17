package transport

import (
	"bufio"
	"fmt"
	"net"
	"sync"
	"time"

	"easyrpc/codec"
	"easyrpc/common"
)

// Transport 传输层接口
type Transport interface {
	ListenAndServe() error
	Connect(address string) (Connection, error)
	Shutdown() error
}

// Connection 连接接口
type Connection interface {
	Send(request *common.RPCRequest) error
	Receive() (*common.RPCResponse, error)
	Close() error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
}

// Handler 消息处理器
type Handler interface {
	HandleRequest(conn Connection, req *common.RPCRequest) (*common.RPCResponse, error)
}

// TCPTransport TCP传输实现
type TCPTransport struct {
	address      string
	listener     net.Listener
	codec        *codec.RPCCodec
	handler      Handler
	connMutex    sync.RWMutex
	connections  map[net.Conn]bool
	shutdownChan chan struct{}
	wg           sync.WaitGroup
}

// NewTCPTransport 创建TCP传输层
func NewTCPTransport(address string, rpcCodec *codec.RPCCodec) *TCPTransport {
	return &TCPTransport{
		address:      address,
		codec:        rpcCodec,
		connections:  make(map[net.Conn]bool),
		shutdownChan: make(chan struct{}),
	}
}

// ListenAndServe 启动监听服务
func (t *TCPTransport) ListenAndServe() error {
	listener, err := net.Listen("tcp", t.address)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", t.address, err)
	}

	t.listener = listener
	fmt.Printf("TCP server listening on %s\n", t.address)

	// 接受连接
	for {
		conn, err := listener.Accept()
		if err != nil {
			select {
			case <-t.shutdownChan:
				return nil // 正常关闭
			default:
				return fmt.Errorf("accept error: %w", err)
			}
		}

		// 添加到连接池
		t.connMutex.Lock()
		t.connections[conn] = true
		t.connMutex.Unlock()

		// 处理连接
		t.wg.Add(1)
		go t.handleConnection(conn)
	}
}

// Connect 建立连接
func (t *TCPTransport) Connect(address string) (Connection, error) {
	conn, err := net.DialTimeout("tcp", address, 30*time.Second)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to %s: %w", address, err)
	}

	return &TCPConnection{
		conn:  conn,
		codec: t.codec,
	}, nil
}

// Shutdown 关闭传输层
func (t *TCPTransport) Shutdown() error {
	close(t.shutdownChan)

	// 关闭监听器
	if t.listener != nil {
		t.listener.Close()
	}

	// 关闭所有连接
	t.connMutex.Lock()
	for conn := range t.connections {
		conn.Close()
	}
	t.connMutex.Unlock()

	// 等待所有连接处理完成
	t.wg.Wait()

	return nil
}

// SetHandler 设置消息处理器
func (t *TCPTransport) SetHandler(handler Handler) {
	t.handler = handler
}

// handleConnection 处理单个连接
func (t *TCPTransport) handleConnection(conn net.Conn) {
	defer func() {
		conn.Close()
		t.connMutex.Lock()
		delete(t.connections, conn)
		t.connMutex.Unlock()
		t.wg.Done()
	}()

	reader := bufio.NewReader(conn)

	for {
		select {
		case <-t.shutdownChan:
			return
		default:
		}

		// 设置读取超时
		conn.SetReadDeadline(time.Now().Add(60 * time.Second))

		// 读取数据长度
		lengthBytes := make([]byte, 4)
		_, err := reader.Read(lengthBytes)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue // 超时继续
			}
			return // 连接错误或关闭
		}

		// 解析数据长度
		length := int(lengthBytes[0])<<24 | int(lengthBytes[1])<<16 | int(lengthBytes[2])<<8 | int(lengthBytes[3])
		if length <= 0 || length > 1024*1024 { // 限制最大1MB
			continue
		}

		// 读取数据
		data := make([]byte, length)
		totalRead := 0
		for totalRead < length {
			n, err := reader.Read(data[totalRead:])
			if err != nil {
				return
			}
			totalRead += n
		}

		// 解码请求
		req, err := t.codec.DecodeRequest(data)
		if err != nil {
			fmt.Printf("Failed to decode request: %v\n", err)
			continue
		}

		// 处理请求
		var resp *common.RPCResponse
		if t.handler != nil {
			resp, err = t.handler.HandleRequest(&TCPConnection{conn: conn, codec: t.codec}, req)
			if err != nil {
				resp = common.NewRPCResponse(req.ID, nil, err)
			}
		} else {
			resp = common.NewRPCResponse(req.ID, nil, common.ErrServiceNotFound)
		}

		// 编码响应
		respData, err := t.codec.EncodeResponse(resp)
		if err != nil {
			fmt.Printf("Failed to encode response: %v\n", err)
			continue
		}

		// 发送响应
		respLength := len(respData)
		lengthHeader := make([]byte, 4)
		lengthHeader[0] = byte(respLength >> 24)
		lengthHeader[1] = byte(respLength >> 16)
		lengthHeader[2] = byte(respLength >> 8)
		lengthHeader[3] = byte(respLength)

		// 先发送长度，再发送数据
		if _, err := conn.Write(lengthHeader); err != nil {
			return
		}
		if _, err := conn.Write(respData); err != nil {
			return
		}
	}
}

// TCPConnection TCP连接实现
type TCPConnection struct {
	conn  net.Conn
	codec *codec.RPCCodec
	mutex sync.Mutex
}

// Send 发送请求
func (c *TCPConnection) Send(request *common.RPCRequest) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	// 编码请求
	data, err := c.codec.EncodeRequest(request)
	if err != nil {
		return fmt.Errorf("failed to encode request: %w", err)
	}

	// 构造数据包
	length := len(data)
	lengthHeader := make([]byte, 4)
	lengthHeader[0] = byte(length >> 24)
	lengthHeader[1] = byte(length >> 16)
	lengthHeader[2] = byte(length >> 8)
	lengthHeader[3] = byte(length)

	// 发送长度和数据
	if _, err := c.conn.Write(lengthHeader); err != nil {
		return fmt.Errorf("failed to send length: %w", err)
	}

	if _, err := c.conn.Write(data); err != nil {
		return fmt.Errorf("failed to send data: %w", err)
	}

	return nil
}

// Receive 接收响应
func (c *TCPConnection) Receive() (*common.RPCResponse, error) {
	// 读取长度
	lengthBytes := make([]byte, 4)
	_, err := c.conn.Read(lengthBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to read length: %w", err)
	}

	// 解析长度
	length := int(lengthBytes[0])<<24 | int(lengthBytes[1])<<16 | int(lengthBytes[2])<<8 | int(lengthBytes[3])
	if length <= 0 || length > 1024*1024 { // 限制最大1MB
		return nil, fmt.Errorf("invalid data length: %d", length)
	}

	// 读取数据
	data := make([]byte, length)
	totalRead := 0
	for totalRead < length {
		n, err := c.conn.Read(data[totalRead:])
		if err != nil {
			return nil, fmt.Errorf("failed to read data: %w", err)
		}
		totalRead += n
	}

	// 解码响应
	response, err := c.codec.DecodeResponse(data)
	if err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	return response, nil
}

// Close 关闭连接
func (c *TCPConnection) Close() error {
	return c.conn.Close()
}

// LocalAddr 获取本地地址
func (c *TCPConnection) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

// RemoteAddr 获取远程地址
func (c *TCPConnection) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

// SetDeadline 设置读写超时
func (c *TCPConnection) SetDeadline(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	c.conn.SetDeadline(deadline)
}

// ClientPool 客户端连接池
type ClientPool struct {
	codec    *codec.RPCCodec
	pools    map[string][]*TCPConnection
	mutex    sync.RWMutex
	maxConns int
	maxIdle  time.Duration
}

// NewClientPool 创建客户端连接池
func NewClientPool(codec *codec.RPCCodec, maxConns int, maxIdle time.Duration) *ClientPool {
	pool := &ClientPool{
		codec:    codec,
		pools:    make(map[string][]*TCPConnection),
		maxConns: maxConns,
		maxIdle:  maxIdle,
	}

	// 启动清理协程
	go pool.cleanupIdleConnections()

	return pool
}

// Get 获取连接
func (p *ClientPool) Get(address string) (*TCPConnection, error) {
	p.mutex.RLock()
	conns, exists := p.pools[address]
	p.mutex.RUnlock()

	if exists && len(conns) > 0 {
		p.mutex.Lock()
		if len(p.pools[address]) > 0 {
			conn := p.pools[address][len(p.pools[address])-1]
			p.pools[address] = p.pools[address][:len(p.pools[address])-1]
			p.mutex.Unlock()

			// 检查连接是否有效
			if conn.isValid() {
				return conn, nil
			}
			conn.Close()
		} else {
			p.mutex.Unlock()
		}
	}

	// 创建新连接
	return p.createConnection(address)
}

// Put 归还连接
func (p *ClientPool) Put(address string, conn *TCPConnection) {
	if !conn.isValid() {
		conn.Close()
		return
	}

	p.mutex.Lock()
	defer p.mutex.Unlock()

	if len(p.pools[address]) < p.maxConns {
		p.pools[address] = append(p.pools[address], conn)
	} else {
		conn.Close()
	}
}

// createConnection 创建新连接
func (p *ClientPool) createConnection(address string) (*TCPConnection, error) {
	conn, err := net.DialTimeout("tcp", address, 30*time.Second)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to %s: %w", address, err)
	}

	return &TCPConnection{
		conn:  conn,
		codec: p.codec,
	}, nil
}

// isValid 检查连接是否有效
func (c *TCPConnection) isValid() bool {
	if c.conn == nil {
		return false
	}

	// 简单检查：设置1秒超时，尝试读取
	c.conn.SetReadDeadline(time.Now().Add(time.Second))
	one := make([]byte, 1)
	_, err := c.conn.Read(one)
	c.conn.SetReadDeadline(time.Time{}) // 清除超时

	// 如果是超时错误，说明连接是活跃的
	if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		return true
	}

	// 其他错误说明连接已断开
	return err == nil
}

// cleanupIdleConnections 清理空闲连接
func (p *ClientPool) cleanupIdleConnections() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	for range ticker.C {
		p.mutex.Lock()
		for address, conns := range p.pools {
			var activeConns []*TCPConnection
			for _, conn := range conns {
				if conn.isValid() {
					activeConns = append(activeConns, conn)
				} else {
					conn.Close()
				}
			}
			p.pools[address] = activeConns
		}
		p.mutex.Unlock()
	}
}

// Close 关闭连接池
func (p *ClientPool) Close() {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	for address, conns := range p.pools {
		for _, conn := range conns {
			conn.Close()
		}
		delete(p.pools, address)
	}
}
