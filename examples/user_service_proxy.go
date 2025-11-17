package examples

import (
	"context"

	"easyrpc/client"
)

// UserServiceProxy UserService的代理实现
type UserServiceProxy struct {
	client *client.RPCClient
}

// NewUserServiceProxy 创建用户服务代理
func NewUserServiceProxy(rpcClient *client.RPCClient) *UserServiceProxy {
	return &UserServiceProxy{
		client: rpcClient,
	}
}

// GetUser 获取用户
func (p *UserServiceProxy) GetUser(id int64) (*User, error) {
	ctx := context.Background()
	result, err := p.client.Call(ctx, "UserService", "GetUser", id)
	if err != nil {
		return nil, err
	}

	if user, ok := result.(*User); ok {
		return user, nil
	}

	// 如果类型不匹配，尝试转换
	if userMap, ok := result.(map[string]interface{}); ok {
		return convertMapToUser(userMap), nil
	}

	return nil, nil
}

// CreateUser 创建用户
func (p *UserServiceProxy) CreateUser(user *User) (*User, error) {
	ctx := context.Background()
	result, err := p.client.Call(ctx, "UserService", "CreateUser", user)
	if err != nil {
		return nil, err
	}

	if createdUser, ok := result.(*User); ok {
		return createdUser, nil
	}

	// 如果类型不匹配，尝试转换
	if userMap, ok := result.(map[string]interface{}); ok {
		return convertMapToUser(userMap), nil
	}

	return nil, nil
}

// UpdateUser 更新用户
func (p *UserServiceProxy) UpdateUser(user *User) (*User, error) {
	ctx := context.Background()
	result, err := p.client.Call(ctx, "UserService", "UpdateUser", user)
	if err != nil {
		return nil, err
	}

	if updatedUser, ok := result.(*User); ok {
		return updatedUser, nil
	}

	// 如果类型不匹配，尝试转换
	if userMap, ok := result.(map[string]interface{}); ok {
		return convertMapToUser(userMap), nil
	}

	return nil, nil
}

// DeleteUser 删除用户
func (p *UserServiceProxy) DeleteUser(id int64) (bool, error) {
	ctx := context.Background()
	result, err := p.client.Call(ctx, "UserService", "DeleteUser", id)
	if err != nil {
		return false, err
	}

	if deleted, ok := result.(bool); ok {
		return deleted, nil
	}

	return false, nil
}

// ListUsers 列出所有用户
func (p *UserServiceProxy) ListUsers() ([]*User, error) {
	ctx := context.Background()
	result, err := p.client.Call(ctx, "UserService", "ListUsers")
	if err != nil {
		return nil, err
	}

	if userList, ok := result.([]*User); ok {
		return userList, nil
	}

	// 如果类型不匹配，尝试转换
	if userMaps, ok := result.([]interface{}); ok {
		users := make([]*User, len(userMaps))
		for i, userMap := range userMaps {
			if um, ok := userMap.(map[string]interface{}); ok {
				users[i] = convertMapToUser(um)
			}
		}
		return users, nil
	}

	return []*User{}, nil
}

// convertMapToUser 将map转换为User结构体
func convertMapToUser(userMap map[string]interface{}) *User {
	user := &User{}

	if id, ok := userMap["id"].(float64); ok {
		user.ID = int64(id)
	}
	if name, ok := userMap["name"].(string); ok {
		user.Name = name
	}
	if email, ok := userMap["email"].(string); ok {
		user.Email = email
	}
	if age, ok := userMap["age"].(float64); ok {
		user.Age = int(age)
	}
	if createAt, ok := userMap["createAt"].(float64); ok {
		user.CreateAt = int64(createAt)
	}
	if updateAt, ok := userMap["updateAt"].(float64); ok {
		user.UpdateAt = int64(updateAt)
	}

	return user
}
