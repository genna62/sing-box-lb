### 结构

```json
{
  "type": "loadbalance",
  "tag": "auto",

  "outbounds": ["proxy-a", "proxy-b", "proxy-c"],
  "strategy": "round-robin",
  "fallback": "",
  "url": "",
  "interval": "",
  "idle_timeout": ""
}
```

### 字段

#### outbounds

==必填==

用于负载均衡的出站标签列表。

#### strategy

负载均衡策略

| 模式                | 说明                     |
| :------------------ | :------------------------ |
| `round-robin`       | 按顺序循环每个出站          |
| `least-connections` | 选择活跃连接最少的出站      |
| `source-hash`       | 根据客户端 IP 哈希选择      |
| `consistent-hash`   | 一致性哈希环                |

默认使用 `round-robin`。

#### fallback

当所有组成员都不健康时使用的出站。

不能指向组。默认使用列表中的第一个出站。

#### url

用于测试的链接。默认使用 `https://www.gstatic.com/generate_204`。

#### interval

测试间隔。默认使用 `3m`。

#### idle_timeout

空闲超时。默认使用 `30m`。

只有 LoadBalance URLTest 失败会计入成员的连续失败次数。连续第一、第二次失败会保留成员现有的健康和可选状态，第三次失败才会移除已有健康状态。一次成功的 LoadBalance URLTest 会写入健康状态，并将其连续失败次数清零。所有成员均不可用时，将使用配置的 `fallback` 出站。
