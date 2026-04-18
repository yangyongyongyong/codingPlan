# Xunfei Coding Plan for Codex

把讯飞 Coding Plan 的 OpenAI 兼容接口包装成一个 `Responses-first` 代理，供 Codex 使用。

文件：

- [xunFeiCodingPlanForCodex.py](/Users/thomas990p/codingPlan/xunFeiCodingPlanForCodex.py)
- [xunFeiCodingPlanForCodex.sqlite3](/Users/thomas990p/codingPlan/xunFeiCodingPlanForCodex.sqlite3)

当前约束：

- 对外主接口是 `Responses API`
- `chat/completions` 和 `completions` 只是兼容层
- 模型名固定为 `astron-code-latest`
- Codex 的 provider 名不要用 `openai`，改用自定义名字，比如 `xunfei`
- 只允许本机和私网来源访问

## 架构图

```plantuml
@startuml
title Xunfei Coding Plan for Codex

actor "Codex App" as Codex
actor "兼容客户端" as Client

rectangle "局域网 / 本机" {
  component "Responses-first Proxy\nxunFeiCodingPlanForCodex.py" as Proxy
  database "SQLite\nresponses\nresponse_input_items\nusage_log" as DB
  component "Console Logs" as Logs
}

cloud "讯飞 HTTP 推理服务\nchat/completions\nmodel=astron-code-latest" as XFYun
cloud "讯飞 WebSocket 协议\n本轮不接入" as WS

Codex --> Proxy : /v1/responses
Client --> Proxy : /v1/chat/completions\n/v1/completions

Proxy --> Proxy : Responses -> chat/completions\n固定模型名\nextra_body / extra_headers 映射
Proxy --> DB : response / input_items / usage 持久化
Proxy --> Logs : 请求与 token 统计日志
Proxy --> XFYun : HTTP 请求\nreasoning_effort\nenable_thinking\nsearch_disable\nshow_ref_label\nresponse_format\nstream_options

WS ..> Proxy : 不纳入当前实现

note right of Proxy
仅允许本机和私网来源访问
对 Codex 暴露 Responses API
对上游走讯飞 HTTP 协议
end note

@enduml
```

## 0. 讯飞 HTTP 协议对齐说明

当前代理对齐的是讯飞 Spark HTTP 推理协议，不处理 WebSocket。

参考文档：

- [讯飞 HTTP 推理服务协议](https://www.xfyun.cn/doc/spark/%E6%8E%A8%E7%90%86%E6%9C%8D%E5%8A%A1-http.html#_2-%E6%8E%A5%E5%8F%A3%E8%AF%B7%E6%B1%82)
- [讯飞 WebSocket 推理服务协议](https://www.xfyun.cn/doc/spark/%E6%8E%A8%E7%90%86%E6%9C%8D%E5%8A%A1-websocket.html)

讯飞 HTTP 主入口采用 OpenAI 兼容的 `chat/completions` 风格。当前代理内部会把 Codex 发来的 `Responses API` 请求转换成讯飞 HTTP `chat/completions` 请求。

核心请求字段：

- `model`
- `messages`
- `stream`
- `temperature`
- `max_tokens`
- `tools`
- `tool_choice`

讯飞文档里的字段归属：

- `reasoning_effort` 放在 `extra_body`
- `enable_thinking` 放在 `extra_body`
- `search_disable` 放在 `extra_body`
- `show_ref_label` 放在 `extra_body`
- `response_format` 放在 `extra_body`
- `stream_options` 放在 `extra_body`
- `lora_id` 放在 `extra_headers`

当前代理的处理方式：

- 对外继续暴露 `Responses API`
- 内部统一转成讯飞 HTTP `chat/completions`
- 收到 `model_reasoning_effort` 时，会映射到讯飞的 `extra_body.reasoning_effort`
- 若请求显式传了 `reasoning_effort`，它优先级高于 `model_reasoning_effort`
- `enable_thinking` 会映射到 `extra_body.enable_thinking`

为什么这轮不接 WebSocket：

- 讯飞 WebSocket 协议不是 OpenAI 兼容报文
- 它需要单独的签名和报文结构处理
- 不能直接作为 Codex 的兼容上游
- 当前这个代理的职责是给 Codex 提供稳定的 OpenAI `Responses` 兼容层，因此本轮只接 HTTP

## 1. 环境变量

先配置讯飞上游参数：

```bash
export xunfei_api_key='你的讯飞 Coding Plan API Key'
export xunfei_modelid='astron-code-latest'
export xunfei_openai_url='https://maas-coding-api.cn-huabei-1.xf-yun.com/v2'
```

可选代理参数：

```bash
export XUNFEI_PROXY_HOST='0.0.0.0'
export XUNFEI_PROXY_PORT='8787'
export XUNFEI_PROXY_LOG_ENABLED='1'
export XUNFEI_PROXY_DB_PATH='/Users/thomas990p/codingPlan/xunFeiCodingPlanForCodex.sqlite3'
export XUNFEI_PROXY_TIMEOUT_SECONDS='600'
```

注意：

- `export` 只对当前 shell 会话生效
- 如果你开了一个新终端再启动脚本，没有重新 `export`，就会出现 `Missing xunfei_api_key`

推荐启动方式：

```bash
cd /Users/thomas990p/codingPlan
source .venv/bin/activate
export xunfei_api_key='你的讯飞 Coding Plan API Key'
export xunfei_modelid='astron-code-latest'
export xunfei_openai_url='https://maas-coding-api.cn-huabei-1.xf-yun.com/v2'
python xunFeiCodingPlanForCodex.py
```

## 2. 虚拟环境

当前项目虚拟环境在：

- [`.venv`](/Users/thomas990p/codingPlan/.venv)

如果需要重新激活：

```bash
cd /Users/thomas990p/codingPlan
source .venv/bin/activate
```

## 3. 启动

```bash
cd /Users/thomas990p/codingPlan
source .venv/bin/activate
python xunFeiCodingPlanForCodex.py
```

默认监听：

- `http://0.0.0.0:8787`

健康检查：

```bash
curl http://127.0.0.1:8787/health
```

## 4. 接口

主接口：

- `GET /v1/models`
- `POST /v1/responses`
- `POST /v1/responses/compact`
- `GET /v1/responses/{response_id}`
- `GET /v1/responses/{response_id}/input_items`
- `POST /v1/responses/{response_id}/cancel`

兼容接口：

- `POST /v1/chat/completions`
- `POST /v1/completions`

`/v1/models` 当前只会返回一个模型：

- `astron-code-latest`

## 5. Codex 接入示例

### 5.1 基本原则

- `model` 固定写 `astron-code-latest`
- `model_provider` 不要写 `openai`
- 自定义 provider 名建议写成 `xunfei`

### 5.2 `~/.codex/config.toml` 示例

```toml
model = "astron-code-latest"
model_provider = "xunfei"

[model_providers.xunfei]
name = "xunfei-coding-plan"
base_url = "http://127.0.0.1:8787/v1"
wire_api = "responses"
env_key = "OPENAI_API_KEY"
```

然后给 Codex 一个占位 key：

```bash
export OPENAI_API_KEY='dummy'
```

说明：

- 这里的 `OPENAI_API_KEY` 只是给 Codex 本地配置层占位
- 真正发到讯飞上游的 key 来自 `xunfei_api_key`
- 代理当前不校验客户端传进来的 Bearer token

如果你要让别的局域网机器连这个代理，把 `base_url` 改成你的局域网地址：

```toml
base_url = "http://192.168.1.23:8787/v1"
```

## 6. Responses 示例

### 6.1 非流式

```bash
curl http://127.0.0.1:8787/v1/responses \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer dummy' \
  -d '{
    "model": "astron-code-latest",
    "input": [
      {
        "type": "message",
        "role": "user",
        "content": [
          {
            "type": "input_text",
            "text": "写一个 Python hello world"
          }
        ]
      }
    ]
  }'
```

### 6.2 流式

```bash
curl http://127.0.0.1:8787/v1/responses \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer dummy' \
  -N \
  -d '{
    "model": "astron-code-latest",
    "stream": true,
    "input": [
      {
        "type": "message",
        "role": "user",
        "content": [
          {
            "type": "input_text",
            "text": "生成一个 FastAPI 示例"
          }
        ]
      }
    ]
  }'
```

### 6.3 思考深度示例

推荐直接给代理传 `model_reasoning_effort`，代理会把它映射到讯飞的 `extra_body.reasoning_effort`：

```bash
curl http://127.0.0.1:8787/v1/responses \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer dummy' \
  -d '{
    "model": "astron-code-latest",
    "model_reasoning_effort": "medium",
    "enable_thinking": true,
    "input": [
      {
        "type": "message",
        "role": "user",
        "content": [
          {
            "type": "input_text",
            "text": "分析这个函数的时间复杂度"
          }
        ]
      }
    ]
  }'
```

说明：

- `model_reasoning_effort` 支持 `low` / `medium` / `high`
- 如果你直接传 `reasoning_effort`，它会覆盖 `model_reasoning_effort`
- `enable_thinking` 是单独的开关，不会覆盖 `reasoning_effort`
- 非法的 `reasoning_effort` 值会被代理忽略，并写日志

## 7. Chat Completions 兼容示例

```bash
curl http://127.0.0.1:8787/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer dummy' \
  -d '{
    "model": "astron-code-latest",
    "messages": [
      {
        "role": "user",
        "content": "写一个 JavaScript 函数，返回数组最大值"
      }
    ]
  }'
```

## 8. Completions 兼容示例

```bash
curl http://127.0.0.1:8787/v1/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer dummy' \
  -d '{
    "model": "astron-code-latest",
    "prompt": "Write a one-line Bash script to print current time"
  }'
```

## 9. SQLite 落库

默认数据库：

- [xunFeiCodingPlanForCodex.sqlite3](/Users/thomas990p/codingPlan/xunFeiCodingPlanForCodex.sqlite3)

主要表：

- `responses`
- `response_input_items`
- `usage_log`

`usage_log` 关键字段：

- `dt`
- `api_request_num_today`
- `call_total_today`
- `current_input_token`
- `current_input_token_cached`
- `current_output_token`
- `endpoint`
- `response_id`
- `status_code`
- `created_at`

这些统计会写入 SQLite，脚本重启后继续累积。

## 10. 日志

开启：

```bash
export XUNFEI_PROXY_LOG_ENABLED='1'
```

关闭：

```bash
export XUNFEI_PROXY_LOG_ENABLED='0'
```

日志里会输出这些关键字段：

- `dt`
- `api_request_num_today`
- `call_total_today`
- `current_input_token`
- `current_input_token_cached`
- `current_output_token`
- `response_id`
- `status_code`

## 11. 已知限制

- 当前是单文件代理，适合个人或轻量局域网使用
- 代理不做客户端 Bearer token 鉴权
- `responses/compact` 是本地自实现
- 上游能力依赖讯飞 `chat/completions` 的兼容程度
- 还没有补图片、音频、文件等完整 OpenAI 能力
