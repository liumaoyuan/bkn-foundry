# 通过 MCP 调用知识网络函数

外部系统使用支持 Streamable HTTP 的 MCP 客户端连接 `https://<平台域名>/api/agent-retrieval/v1/mcp/`，在请求头携带 `Authorization: Bearer <访问令牌>`。完成 MCP 初始化后，用 `tools/list` 确认服务已提供 `execute_function`。

调用者需要目标知识网络的执行权限，检索还需查看权限。代码函数须已挂载到该网络，所属工具箱已发布，且函数已启用。API 和 MCP 工具仍用 `execute_tool`。

**页面测试使用沙箱，外部 MCP 调用会正式执行函数。** 在页面点击“测试运行”时，Studio 读取已保存的代码和依赖，交给执行工厂的 `/function/sandbox` 运行。需要有权读取函数代码，并具备 `function/adhoc` 的执行权限。沙箱不注入 BKN 访问令牌和交互上下文，依赖 BKN 身份的代码可能无法运行。请使用测试数据，函数自行访问外部服务仍可能产生实际影响。

复制出的 MCP 模板用于正式调用。首次联调建议选只读函数。超时或连接中断后先核对执行记录，避免重复写入。

## 1. 获取调用上下文

以下 JSON 都是 MCP 客户端传给 `tools/call` 的 `params`。启用交互追踪时，先调用以下工具，保存返回的 `conversation_id` 和 `interaction_id`。如服务未启用交互追踪且未提供生命周期工具，可跳过开始和结束步骤，并省略 `bkn_context`。

```json
{
  "name": "bkn_start_interaction",
  "arguments": {
    "agent_name": "inventory-client",
    "conversation_mode": "new",
    "question": "查询指定商品的库存"
  }
}
```

## 2. 获取函数标识

在 Studio 的知识网络函数列表打开“测试运行”，可复制带真实网络和函数标识的 MCP 调用模板，补齐必填值和交互上下文后直接进入第 3 步。也可通过以下调用检索，示例中的 ID 请替换为实际值。

```json
{
  "name": "search_capabilities",
  "arguments": {
    "kn_id": "kn_demo",
    "types": ["function"],
    "metadata_types": ["function"],
    "query": "库存",
    "response_format": "json",
    "bkn_context": { "conversation_id": "conv_demo", "interaction_id": "int_demo" }
  }
}
```

从 `capabilities` 选择目标函数。将 `owner_id` 填入 `toolbox_id`，将 `capability_id` 填入 `tool_id`，按 `input_schema` 填写内层 `arguments`。无参函数传 `{}`。令牌只放在请求头。

## 3. 调用并判断结果

```json
{
  "name": "execute_function",
  "arguments": {
    "kn_id": "kn_demo",
    "toolbox_id": "box_inventory",
    "tool_id": "get_stock",
    "arguments": { "sku": "A001" },
    "bkn_context": { "conversation_id": "conv_demo", "interaction_id": "int_demo" }
  }
}
```

先检查 HTTP 状态、JSON-RPC `error` 和 MCP `result.isError`。成功收到响应后读取 `result.structuredContent` 或解析文本中的 JSON。若 `status_code >= 400` 或 `body.exit_code` 非零，按执行失败处理。业务字段取自该函数的实际返回值。

## 4. 结束交互

在同一 MCP 会话中结束交互，成功时提交简短摘要。失败时也应结束交互，将 `outcome` 改为 `failed` 并用 `reason` 替代 `answer`，避免记录敏感参数。

```json
{
  "name": "bkn_finish_interaction",
  "arguments": {
    "interaction_id": "int_demo",
    "outcome": "completed",
    "answer": "库存查询已完成"
  }
}
```
