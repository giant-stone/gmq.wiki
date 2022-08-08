## 消费队列实现IMDB Top250 数据的爬取

爬虫是一种常见的网络应用，但短时间内大量爬取相同网站的数据可能被封锁IP，gmq提供的自定义速率的消费队列可以有效避免上述问题
接下来，我们将使用gmq的消息队列一次性将需要爬取的详情页加入任务队列，然后创建一个简单的爬虫服务器按照一定地时间间隔来爬取和解析数据

准备工作
- 安装 Go 最新 stable 版本
- 安装 Redis 最新 stable 版本，并启动一个 Redis 实例
- 安装 gmq 最新版本，终端中执行命令 `go get -u github.com/giant-stone/gmq@latest`

### 爬取所有IMDB Top250电影的详情页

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

const (
	queueName        = "crawlIMDB"
	IMDBPrefix       = "https://imdb.com"
	Source           = "IMDB"
	UniqIn           = 60 * 60 * 24 // seconds ， 防止重复入队
	ProcessdInterval = 10           // seconds ， 处理间隔，避免IP被封
)

func RunCrawlClient(ctx context.Context, broker gmq.Broker) {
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
import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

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
		link := strings.Split(string(msg.GetPayload()), ":")[1]
		link = strings.Trim(link, "\"{} ")

		resp, err := http.Get(IMDBPrefix + link)
		if err != nil {
			return &ErrCrawlIMDB{msgId, "http.Get", err.Error()}
		}
		buf, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return &ErrCrawlIMDB{msgId, "http.Get", err.Error()}
		}
		ms, err := parseDetail(buf)
		if err != nil {
			return &ErrCrawlIMDB{msgId, "parseDetail", err.Error()}
		}
		// 持久化
		err = persistence(ms)
		if err != nil {
			return &ErrCrawlIMDB{msgId, "persistence", err.Error()}
		}
		title, year := ms.Title, ms.Year
		log.Printf("%s: Title: %s, Year: %s", msgId, title, year)
		return nil
	}))

	go srv.Run(mux)
	select {}
}

type movie struct {
	Title string
	Year  string
	// other field ...
}

var re = regexp.MustCompile(`<title>(.*)\((.*)\).*</title>`)

func parseDetail(buf []byte) (*movie, error) {
	tmp := re.FindStringSubmatch(string(buf))

	title, err := url.PathUnescape(tmp[1])
	if err != nil {
		return nil, err
	}
	year := tmp[2]

	return &movie{Title: title, Year: year}, nil
}

func persistence(ms *movie) error {
	// 写入文件或数据库
	return nil
}
```

### 启动Client 和Server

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
运行后，client 的会在broker中添加消息

<img width="1394" alt="截屏2022-08-08 16 01 30" src="https://user-images.githubusercontent.com/38523311/183370176-13bf25e4-4e3e-41fe-8bb1-407781aebfcb.png">

srv会每隔10s爬取一次数据

<img width="916" alt="截屏2022-08-08 16 02 34" src="https://user-images.githubusercontent.com/38523311/183370416-845c0e56-b8f5-4629-a03b-7c14ab27fa22.png">

