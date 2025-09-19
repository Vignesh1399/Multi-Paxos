package redis

import (
	"context"
	"paxos/myinterface"

	"github.com/redis/go-redis/v9"
)

// Ensure RedisClient implements the Store interface
var _ myinterface.Store = (*RedisClient)(nil)

type RedisClient struct {
	rdb_client *redis.Client
}

func NewRedisClient(addr string) *RedisClient {
	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: "", // no password set
		DB:       0,  // use default DB
	})
	return &RedisClient{rdb_client: rdb}
}

func (r *RedisClient) GetKey(ctx context.Context, key string) (string, error) {
	val, err := r.rdb_client.Get(ctx, key).Result()
	return val, err
}

func (r *RedisClient) StoreKey(ctx context.Context, key string, value string) error {
	return r.rdb_client.Set(ctx, key, value, 0).Err()
}

func (r *RedisClient) DeleteKey(ctx context.Context, key string) error {
	return r.rdb_client.Del(ctx, key).Err()
}
