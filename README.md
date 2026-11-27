# 主题交换机的多入口路由与强制投递退件

交换机无类型声明时为主题交换机。模式按点分段，* 匹配一个、# 匹配零到多个段。路由回执携带发布 id 与队列的不可复用 uid。

## 输入消息

每个 JSONL 文件是一段独立输入记录。每行包括整数秒点 at、消息名称 kind 与对象 record。at 代表中间件收到消息的时刻，同一秒内按行序提交。业务时间和对应回执引用写在 record 中。

- **queue**　name/uid，必达类别用 category 区分。
- **rule**　rev 携带 exchanges、bindings（from/to/pattern，绑定队列使用 uid）与 alternate 字典。
- **publish**　id/exchange/topic/body，mandatory 及 required 列出必达类别。
- **store**　id/uid 的 stored、denied 或 unknown。
- **drop**　删除 uid 的接收入口。
- **poll**　按 uid 尝试领取。
- **restart**　服务重启。
- **inspect**　查发布 id。

## 示例

- duplicate-path-and-partial-completion.jsonl
- alternate-versus-return.jsonl
- audit-pending-and-query.jsonl

## 服务

`topic_exchange/` 是本地主题交换服务，只用标准库。回放示例：

    python3 -m topic_exchange                      # 回放 examples
    python3 -m topic_exchange examples --json      # 完整 JSON 回执
    python3 -m topic_exchange examples --explain p # 查看发布 p 的路径与欠下的写入
    python3 -m unittest discover -v

规则与语义：

- **快照**　每条 `rule` 是完整修订版；发布在提交时按当时已接纳的交换机、
  绑定与存活队列计算目标，之后改名、改建绑定或重建队列都不改变旧发布。
- **多路径与环路**　绑定可指向交换机或队列 uid；同一队列经多条合法路径命中
  只有一条写入义务，所有合法路径都会被记录。路径中的环路被切除。
- **备用交换机**　下发交换机完全没有命中时才启用 `alternate`，且可继续沿备用
  链查找；备用链也不成环。备用也匹配不到且 `mandatory` 为真时退件，否则
  报告 unroutable。已有命中但下游只回报 unknown 时是未决，绝不转用备用。
- **必达类别**　`required` 列出必达类别；队列类别为 `audit` 的目标自动必达。
  任一必达类别未入队就不能报告完整。
- **回执结论**　`delivered`（全部入队且必达齐备）、`partial`（有入队也有明确
  拒收/必达缺失，绝不退件也不抹掉已入队内容）、`returned`（强制投递且一个
  队列都没收下）、`denied`（非强制且全部明确拒收）、`unroutable`（非强制且无
  目标）、`pending`（仍有目标未给终局证据）。
- **队列代次**　`uid` 不可复用；`drop` 后未结清的义务等待该代次自身的证据，
  同名重建的新 uid 的回报只会记入 `ignored_evidence`，不能代签。
- **消费与重启**　`poll` 按 uid 领取已真正入队的消息，不受其它目标未决影响；
  `restart` 不重置快照、代次、路径或义务。

## 读取演练资料

运行环境为 Python 3.11，只使用标准库。在根目录运行以下命令可核对文件格式及读取接口。

    python3 scenario_reader.py examples
    python3 -m unittest discover -v

资料读取器会按文件统计各类参与方消息的数量。演练记录只描述各参与方交给系统的输入。
