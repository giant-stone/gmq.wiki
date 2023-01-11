可按需自定义实现 borker ，相关接口定义见 gmq/broker.go
```
type Broker interface {
	Close() error
	Complete(ctx context.Context, msg IMsg) error
	Dequeue(ctx context.Context, queueName string) (*Msg, error)
	DeleteMsg(ctx context.Context, queueName, id string) error
	DeleteQueue(ctx context.Context, queueName string) error
	DeleteAgo(ctx context.Context, queueName string, duration time.Duration) error

	Enqueue(ctx context.Context, msg IMsg, opts ...OptionClient) (*Msg, error)
	Fail(ctx context.Context, msg IMsg, errFail error) error
	GetMsg(ctx context.Context, queueName, id string) (*Msg, error)

	// return a list message id(not internal msgId) of queue with specified name and limit
	ListMsg(ctx context.Context, queueName, state string, limit, offset int64) ([]string, error)

	GetStats(ctx context.Context) ([]*QueueStat, error)
	Init(ctx context.Context, queueName string) error

	Ping(ctx context.Context) error
	GetStatsByDate(ctx context.Context, YYYYMMDD string) (*QueueDailyStat, error)
	GetStatsWeekly(ctx context.Context) ([]*QueueDailyStat, error)
	Pause(ctx context.Context, Queuename string) error
	Resume(ctx context.Context, Queuename string) error

	// SetClock custom internal clock for testing
	SetClock(c Clock)
}
```

其中 Enqueue Dequeue GetStats DeleteAgo Fail Complete 几个接口必须实现，其他按需实现即可。


源码根目录下 `brokeinrmemory.go` 为 in-memory broker（进程纯内存存储）实现。

使用示例 

```
package main

import (
	"context"

	"github.com/giant-stone/gmq/gmq"
	"github.com/giant-stone/go/glogging"
	"github.com/giant-stone/go/gutil"
)

func main() {
	glogging.Init([]string{"stdout"}, "debug")

	maxBytes := 1024 * 1024 * 32
	broker, err := gmq.NewBrokerInMemory(
		&gmq.BrokerInMemoryOpts{MaxBytes: int64(maxBytes)},
	)
	gutil.ExitOnErr(err)

	gmq.NewClientFromBroker(broker)

	srv := gmq.NewServer(context.Background(), broker, nil)
	mux := gmq.NewMux()
	mux.Handle("test", gmq.HandlerFunc(func(ctx context.Context, msg gmq.IMsg) (err error) {
		// 自定义 队列消费者逻辑
		return nil
	}))

	err = srv.Run(mux)
	gutil.ExitOnErr(err)

	select {}
}

```