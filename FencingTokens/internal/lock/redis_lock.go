package lock

import (
	"context"
	"errors"
	"fmt"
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

func Driver() {
	ctx := context.Background()
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	lock := &DistributedLock{
		Client:   client,
		LockKey:  "lock:order101:worker-A",
		FenceKey: "fence:order101:1",
		TTL:      10 * time.Second,
	}

	if err := lock.AcquireLock(ctx); err != nil {
		panic(err)
	}

	fmt.Println("Acquired lock with token:", lock.Token)

	// Update protected Redis resource.
	err := lock.UpdateResource(
		ctx,
		"resource:order:123",
		"PROCESSING",
	)

	if err != nil {
		fmt.Println("Resource update rejected:", err)
	} else {
		fmt.Println("Resource updated successfully")
	}

	// Release lock.
	if err := lock.Release(ctx); err != nil {
		fmt.Println("Lock release failed:", err)
	}

}
