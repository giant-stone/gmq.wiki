## 消费队列实现IMDB Top250 数据的爬取

爬虫是一种常见的网络应用，但短时间内大量爬取相同网站的数据可能被封锁IP，gmq提供的自定义速率的消费队列可以有效避免上述问题
接下来，我们将使用gmq的消息队列一次性将需要爬取的详情页加入任务队列，然后创建一个简单的爬虫服务器按照一定地时间间隔来爬取和解析数据

准备工作
- 安装 Go 最新 stable 版本
- 安装 Redis 最新 stable 版本，并启动一个 Redis 实例
- 安装 gmq 最新版本，终端中执行命令 `go get -u github.com/giant-stone/gmq@latest`

### 爬取所有IMDB Top250电影的详情页

首先确定客户端和服务器使用的queueName
```go
var queueName string

func init() {
	queueName = getCrawlQueue("IMDB")
}

func getCrawlQueue(site string) string {
	return fmt.Sprintf("crawl%s", strings.Title(site))
}
```

定义全局配置变量

```go
const (
        queueName        = "crawlIMDB"
	IMDBPrefix       = "https://imdb.com"
	Source           = "IMDB"
	UniqIn           = 60 * 60 * 24 // seconds ， 防止重复入队
	ProcessdInterval = 10           // seconds ， 处理间隔，避免IP被封
)
```
然后建立创建一个Client， 在client中，我们爬取 [IMDB Top 250](https://imdb.com/chart/top)中的电影链接，创建对应的消息，加入到消息队列中

```go

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/giant-stone/gmq/gmq"
	"github.com/giant-stone/go/gutil"
	"golang.org/x/net/html"
)

func RunCrawlClient(ctx context.Context) {
	// 创建客户端
	cli, err := gmq.NewClientFromBroker(broker)
	gutil.ExitOnErr(err)

	// 爬取数据
	resp, err := http.Get("http://imdb.com/chart/top")
	gutil.ExitOnErr(err)
	doc, err := html.Parse(resp.Body)
	gutil.ExitOnErr(err)
	resp.Body.Close()

	// 解析链接
	re := regexp.MustCompile(`ref_=chttp_tt_.*`)
	var visitNodes func(*html.Node)
	detailsPages := map[int]string{}
	visitNodes = func(n *html.Node) {
		for _, a := range n.Attr {
			if a.Key == "href" && strings.HasPrefix(a.Val, "/title/tt") {
				topIdx := re.Find([]byte(a.Val))
				idx, err := strconv.Atoi(string(topIdx[14:]))
				if err != nil {
					log.Printf("parseURL failed: %s", a.Val)
				}
				detailsPages[idx] = a.Val
			}
		}
	}

	forEachNode(doc, visitNodes)

	// 消息入队
	for i := 1; i <= 250; i++ {
		dp, has := detailsPages[i]
		if !has {
			log.Printf("Enqueue Top %d  movie failed", i)
		}
		cli.Enqueue(ctx, imdbMsg(dp, i), gmq.OptUniqueIn(time.Second*60))
	}
}

// 创建消息
func imdbMsg(url string, TopIndx int) *gmq.Msg {
	return &gmq.Msg{
		Payload: []byte(fmt.Sprintf("{%s: %s}", strconv.Quote("url"), strconv.Quote(url))),
		Id:      "Top" + strconv.Itoa(TopIndx),
		Queue:   queueName,
		State:   "pending",
		Created: time.Now().UnixMilli(),
	}
}

func forEachNode(n *html.Node, next func(n *html.Node)) {
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		forEachNode(c, next)
	}
	if next != nil {
		next(n)
	}
}


```

### 创建爬虫服务器
```go

// 定义错误类型，gmq的服务器（消息处理）失败时，会在Broker（如redis）中写入错误信息，方便后续检查调试。
import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/ggt1024/dataparser/im/imdetail"
	"github.com/giant-stone/go/glogging"

	"github.com/giant-stone/gmq/gmq"
)

type ErrCrawlIMDB struct {
	TopIdx string
	Op     string
	Detail string
}

func (e *ErrCrawlIMDB) Error() string {
	return fmt.Sprintf("while crawl %s movie on IMDB, error(%s), op: %s", e.TopIdx, e.Detail, e.Op)
}

// 定义自定义的消费速率
func workIntervalFunc() time.Duration {
	return time.Second * time.Duration(10)
}

func RunCrawlServer(ctx context.Context, broker gmq.Broker) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	queueName := getCrawlQueue("IMDB")
	srv := gmq.NewServer(ctx, broker, &gmq.Config{Logger: glogging.Sugared,
		QueueCfgs: map[string]*gmq.QueueCfg{
			// 队列名 - 队列配置
			queueName: gmq.NewQueueCfg(
				gmq.OptQueueWorkerNum(1),                    // 配置限制队列只有一个 worker
				gmq.OptWorkerWorkInterval(workIntervalFunc), // 配置限制队列消费间隔
			),
		},
	})
	mux := gmq.NewMux()

	mux.Handle(queueName, gmq.HandlerFunc(func(ctx context.Context, msg gmq.IMsg) error {
		msgId := msg.GetId()
		url := strings.Split(string(msg.GetPayload()), ":")[1]
		url = strings.Trim(url, "\{}" ")

		resp, err := http.Get(IMDBPrefix + url)
		if err != nil {
			return &ErrCrawlIMDB{msgId, "http.Get", err.Error()}
		}
		defer resp.Body.Close()
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			return &ErrCrawlIMDB{msgId, "http.Get", err.Error()}
		}
		ms := parseDetail(buf)
		if err != nil {
			return &ErrCrawlIMDB{msgId, "parseDetail", err.Error()}
		}
		glogging.Sugared.Infof("extract details: %s\n, %+v\n", msgId, ms)
                // 持久化
		err := persistence(ms)
		if err != nil {
			return &ErrCrawlIMDB{msgId, "persistence", err.Error()}
		}
		return nil
	}))

	go srv.Run(mux)
	select {}
}

func parseDetail(but []byte) ms {
}

func persistence(ms interface{}) {
  // 
}

## 启动Client 和Server

```go

import (
	"context"
	"flag"

	"github.com/giant-stone/gmq/demo/Crawl/impl"
	"github.com/giant-stone/go/gutil"

	"github.com/giant-stone/gmq/gmq"
)

func main() {
	const defaultDsn = "redis://127.0.0.1:6379/14"
	var dsn string
	flag.StringVar(&dsn, "d", defaultDsn, "data source name of redis")
	flag.Parse()
	broker, err := gmq.NewBrokerRedis(dsn)
	gutil.ExitOnErr(err)
	impl.RunCrawlClient(context.Background(), broker)
	ctx := context.Background()
	impl.RunCrawlServer(ctx, broker)

	select {}
}

```
