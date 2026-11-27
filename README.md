断线重连时把最后事件标识丢掉了，客户端从头发送，服务端把已经推送过的私密消息又发了一遍：私密消息通道必须保证事件标识单调递增并且可以用于断点续传，客户端重连时必须携带最后收到的事件标识，服务端只从该标识之后继续推送；标识只能绑定当前会话，不得跨用户复用，跨会话的标识不会被接受；事件必须按照产生顺序推送，批量处理时每条连接的状态彼此独立。同一事件不会被推送两次，这是本组件对调用方作出的安全承诺。

## 接口

parse_event(raw) 解析一条事件，返回标识、类型和数据。

check_id_format(event_id) 判断标识格式与长度是否合法。

check_monotonic(store, session, event_id) 判断标识在该会话中是否严格递增且尚未使用。

resume_point(last_id, store, session) 返回断点之后第一条事件的下标。

check_session(event_id, session) 判断标识是否属于该会话。

emit(store, session, events, now) 按顺序推送事件并返回带标识的事件列表。

validate_stream(events, policy) 返回问题列表，问题值为 missing_id、duplicate_id、malformed_id、cross_session。

stream_batch(connections, store) 逐条连接处理并按会话分组返回结果。

## 存储约定

store 为普通字典。store["sessions"] 按会话名保存状态，每个状态包含 last_id、used 与 events 三个键。last_id 是最近一次成功推送的标识或空值，used 是已推送标识的集合，events 是已推送事件列表，事件包含 id、type、data、now。没有历史记录的会话可以不出现在 store 中。

## 运行测试

在仓库根目录执行 python -m pytest tests -q。

## 字段表

| 字段 | 取值 |
| --- | --- |
| 所属领域 | 安全 |
| 子方向 | 漏洞检测与攻防 |
| 任务类型 | Bugfix |
| 语言/框架 | Python 3, pytest |
| 环境可复现等级 | 无外部依赖 |

