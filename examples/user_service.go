package examples

import (
	"fmt"
	"sync"
	"time"
)

// UserService 用户服务接口
type UserService interface {
	GetUser(id int64) (*User, error)
	CreateUser(user *User) (*User, error)
	UpdateUser(user *User) (*User, error)
	DeleteUser(id int64) (bool, error)
	ListUsers() ([]*User, error)
}

// User 用户信息
type User struct {
	ID       int64  `json:"id"`
	Name     string `json:"name"`
	Email    string `json:"email"`
	Age      int    `json:"age"`
	CreateAt int64  `json:"createAt"`
	UpdateAt int64  `json:"updateAt"`
}

// UserServiceImpl 用户服务实现
type UserServiceImpl struct {
	users   map[int64]*User
	counter int64
	mutex   sync.RWMutex
}

// NewUserService 创建用户服务
func NewUserService() *UserServiceImpl {
	return &UserServiceImpl{
		users: make(map[int64]*User),
	}
}

// GetUser 获取用户
func (s *UserServiceImpl) GetUser(id int64) (*User, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	user, exists := s.users[id]
	if !exists {
		return nil, fmt.Errorf("user not found: %d", id)
	}

	return user, nil
}

// CreateUser 创建用户
func (s *UserServiceImpl) CreateUser(user *User) (*User, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if user.Name == "" {
		return nil, fmt.Errorf("user name cannot be empty")
	}

	if user.Email == "" {
		return nil, fmt.Errorf("user email cannot be empty")
	}

	s.counter++
	user.ID = s.counter
	user.CreateAt = time.Now().Unix()
	user.UpdateAt = user.CreateAt

	s.users[user.ID] = user
	return user, nil
}

// UpdateUser 更新用户
func (s *UserServiceImpl) UpdateUser(user *User) (*User, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if user.ID == 0 {
		return nil, fmt.Errorf("user ID cannot be empty")
	}

	existingUser, exists := s.users[user.ID]
	if !exists {
		return nil, fmt.Errorf("user not found: %d", user.ID)
	}

	if user.Name != "" {
		existingUser.Name = user.Name
	}
	if user.Email != "" {
		existingUser.Email = user.Email
	}
	if user.Age > 0 {
		existingUser.Age = user.Age
	}

	existingUser.UpdateAt = time.Now().Unix()

	return existingUser, nil
}

// DeleteUser 删除用户
func (s *UserServiceImpl) DeleteUser(id int64) (bool, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if _, exists := s.users[id]; !exists {
		return false, fmt.Errorf("user not found: %d", id)
	}

	delete(s.users, id)
	return true, nil
}

// ListUsers 列出所有用户
func (s *UserServiceImpl) ListUsers() ([]*User, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	users := make([]*User, 0, len(s.users))
	for _, user := range s.users {
		users = append(users, user)
	}

	return users, nil
}
