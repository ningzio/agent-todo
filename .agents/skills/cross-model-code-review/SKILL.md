---
name: cross-model-code-review
description: "在 AgentTodo review 阶段或跨模型独立审查代码时，先核实评审分支，再独立复测并提交明确 verdict。"
---

# 跨模型代码评审

## 适用场景
AgentTodo review/dev_review 阶段、返工复审或跨机器检查另一执行者分支时使用。保持只读边界，按当前 workflow 提交正式 verdict。

## 操作步骤
1. 完整读取任务、AC、澄清/返工记录，以及开发阶段报告中的分支、commit 和 base SHA。
2. Fetch 后检查远端 task ref、当前 HEAD、merge-base 和工作区状态。若分支不存在、HEAD 回退到 main 或与报告不一致，停止审查并请求补齐/澄清，不对空 diff 作 verdict。
3. 检查完整 diff、路径和格式卫生。按改动类型追踪 UI/API/存储/迁移/缓存，以及版本 token、CSS 层叠、生产配置和临时证据误入等风险。
4. 独立运行验收测试，覆盖新增测试和相关既有回归；按仓库要求运行 lint/单测。比较已知失败时使用相同基线和可比环境，记录失败节点和退出码。
5. 对作者测试设计反向探针，检查假覆盖和边界组合。浏览器改动调用 browser-ui-regression-qc；通过附件接口取回关键证据并和独立复测核对。
6. 将问题分为阻塞和非阻塞。每条阻塞项包含文件/行号、稳定复现步骤、根因、修复建议和应补断言。跨平台、生产访问或工具限制写入验证局限。
7. review 结束前显式调用 submit_stage_result，并传当前工具要求的 verdict（approved 或 changes_requested）。summary 对照每条 AC 写结论、测试计数、基线、非阻塞建议和限制。确认调用成功后再结束。

## 注意事项
- 空 diff、陈旧 HEAD 或远端未推送时，先核实 SHA。
- 只跑新测试可能漏旧回归；只跑全量套件而不列具体失败也无法归因。
- 预期 HTTP 401 等负面流量和 JavaScript/pageerror 分开统计。
- 没有显式 verdict 的正常退出仍可能留下待人工判断状态。
- review 阶段只在临时目录保存探针和证据，不修改跟踪文件。

## 验证方法
提交前核对 HEAD、远端 ref、只读状态和每条 AC 的实测结论。测试结果与日志一致，阻塞项有复现/根因/修复/断言，并成功提交 verdict。
