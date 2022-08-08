## 消费队列实现IMDB Top250 数据的爬取


准备工作
- 安装 Go 最新 stable 版本
- 安装 Redis 最新 stable 版本，并启动一个 Redis 实例
- 安装 gmq 最新版本，终端中执行命令 `go get -u github.com/giant-stone/gmq@latest`

### 爬取所有IMDB Top250电影