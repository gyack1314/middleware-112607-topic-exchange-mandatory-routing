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

## 读取演练资料

运行环境为 Python 3.11，只使用标准库。在根目录运行以下命令可核对文件格式及读取接口。

    python3 scenario_reader.py examples
    python3 -m unittest discover -v

资料读取器会按文件统计各类参与方消息的数量。演练记录只描述各参与方交给系统的输入。
