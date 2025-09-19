package myinterface

import "context"

type Store interface {
	GetKey(ctx context.Context, key string) (string, error)
	StoreKey(ctx context.Context, key string, value string) error
	DeleteKey(ctx context.Context, keys string) error
}
