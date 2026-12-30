package lock

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

var (
	ErrLockNotAcquired = errors.New("lock not acquired")
	ErrStaleToken      = errors.New("stale fencing token")
)

type DistributedLock struct {
	Client   *redis.Client
	LockKey  string
	FenceKey string
	OwnerID  string
	Token    int64
	TTL      time.Duration
}

func (l *DistributedLock) AcquireLock(ctx context.Context) error {
	l.OwnerID = uuid.NewString()
	script := redis.NewScript(`
		local acquired=redis.call(
			'SET',KEYS[1],ARGV[1],'NX','PX',ARGV[2]
		)
		if not acquired then
			return nil
		end
		local token=redis.call('INCR',KEYS[2])
		return token
	`)

	result, err := script.Run(ctx, l.Client, []string{l.LockKey, l.FenceKey}, l.OwnerID, l.TTL.Milliseconds()).Result()
	if err != nil {
		return err
	}

	if result == nil {
		return ErrLockNotAcquired
	}

	l.Token = result.(int64)
	return nil
}

func (l *DistributedLock) UpdateResource(ctx context.Context, resourceKey string, value string) error {
	script := redis.NewScript(
		`local currentToken=redis.call(
				'GET', KEYS[2]
			)
		if currentToken and 
			tonumber(ARGV[1])<=tonumber(currentToken) then
			return 0
		end

		redis.call('SET',KEYS[1],ARGV[2])
		redis.call('SET',KEYS[2],ARGV[1])
		return 1
		`,
	)
	result, err := script.Run(ctx, l.Client, []string{resourceKey, resourceKey + ":fencing"}, l.Token, value).Int()

	if err != nil {
		return err
	}

	if result == 0 {
		return ErrStaleToken
	}

	return nil
}

func (l *DistributedLock) Release(ctx context.Context) error {
	script := redis.NewScript(
		`
			if redis.call('GET',KEYS[1]) == ARGV[1] then
				return redis.call('DEL', KEYS[1])
			end
			return 0	
		`,
	)
	return script.Run(ctx, l.Client, []string{l.LockKey}, l.OwnerID).Err()
}
