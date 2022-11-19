## 消息状态和生命周期

消息状态

    pending 待消费  消息已入队等待空闲 worker (工作协程)消费
    waiting 等待中  worker 从 pending 消费消息但由于消费间隔限制，等待中
    processing 处理中  worker 正处理消息中
    completed 处理完成 消息处理完成（worker handler 没有抛出错误）
    failed 处理失败  消息处理失败，默认自动持久化 3天，过期后删除


消息生命周期状态变化

                                      Dequeue
                           --------------------------------------------------
    Enqueue -> pending -> [waiting] -> processing -> completed(successfully) -> end
                                                \                ^
                                                  \             /
                                                   \           /
                                                    +-> failed

存储中的消息总数 total = pending + waiting + processing + failed